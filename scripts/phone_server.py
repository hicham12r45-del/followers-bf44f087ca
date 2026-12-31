#!/usr/bin/env python3
"""
Cloud Phone v1 — web remote for one Android emulator.

HTTP:
  GET  /                      viewer.html (WebCodecs stream + touch)
  GET  /api/health            {"ok":true,"source":...,"w":..,"h":..}
  GET  /api/state             {"source","frames","clients","w","h","codec"}
  GET  /api/shot?fmt=jpg&w=240&q=30   small JPEG thumbnail
  GET  /api/shot              PNG screenshot (attachment)
  WS   /ws                    H.264 stream (frames) + JSON control + binary touch

Stdlib only. scrcpy-server pushed to /data/local/tmp/scrcpy-server.jar by the workflow.
"""
import base64, collections, hashlib, io, json, os, select, socket, struct
import subprocess, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

try:
    from PIL import Image
except Exception:
    Image = None

ADB = os.environ.get("ADB", "adb")
PORT = int(os.environ.get("PORT", "8080"))
SCRCPY_JAR = os.environ.get("SCRCPY_JAR", "/tmp/scrcpy-server.jar")
SCRCPY_VERSION = os.environ.get("SCRCPY_VERSION", "3.3.4")
SCRCPY_PORT = int(os.environ.get("SCRCPY_PORT", "27183"))

LEVELS = [
    {"id": "low",  "size": 480,  "bps": 500_000,   "fps": 15, "gop": 2},
    {"id": "med",  "size": 720,  "bps": 1_000_000, "fps": 20, "gop": 1},
    {"id": "high", "size": 1024, "bps": 2_000_000, "fps": 24, "gop": 1},
]
cfg = {"level": 1}


def cur():
    return LEVELS[cfg["level"]]


def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


# ---------------------------------------------------------------- adb
def adb(*args, timeout=15, binary=False):
    p = subprocess.run([ADB, *args], capture_output=True, timeout=timeout)
    return p.stdout if binary else p.stdout.decode("utf-8", "replace")


dev = {"pw": 0, "ph": 0}


def refresh_size():
    try:
        out = adb("shell", "wm", "size", timeout=8)
        w = h = 0
        for line in out.splitlines():
            if "size:" in line:
                a, b = line.split(":")[1].strip().split("x")
                w, h = int(a), int(b)
        if w and h:
            dev["pw"], dev["ph"] = w, h
    except Exception as e:
        log("wm size failed:", e)


def device_present():
    try:
        out = subprocess.run([ADB, "devices"], capture_output=True, timeout=10).stdout.decode()
    except Exception:
        return False
    for line in out.splitlines()[1:]:
        p = line.split()
        if len(p) >= 2 and p[1] == "device":
            return True
    return False


def wake_screen():
    try:
        adb("shell", "input", "keyevent", "224", timeout=5)
    except Exception:
        pass


# ---------------------------------------------------------------- H.264 hub
class Hub:
    def __init__(self):
        self.lock = threading.Lock()
        self.clients = set()
        self.sps = self.pps = None
        self.sps_pps = None
        self.gop = []
        self.frames = 0
        self.bytes = 0
        self.last_frame = 0.0
        self.last_key_t = 0.0
        self.last_key_msg = None
        self.last_msg = None
        self.source = "none"
        self.err = "starting"
        self.restarting = False
        self.restarts = 0

    def reset(self):
        with self.lock:
            self.gop = []
            self.sps = self.pps = None
            clients = list(self.clients)
        for c in clients:
            c.need_key()

    @staticmethod
    def split(buf):
        idx = []
        i, n = 0, len(buf)
        while True:
            j = buf.find(b"\x00\x00\x01", i)
            if j < 0:
                break
            s = j - 1 if j > 0 and buf[j - 1] == 0 else j
            idx.append(s)
            i = j + 3
        if not idx:
            return [], buf
        nals = [buf[idx[k]:idx[k + 1]] for k in range(len(idx) - 1)]
        return nals, buf[idx[-1]:]

    def push_nals(self, nals):
        aus = []
        cur_au, cur_vcl = [], False
        for nal in nals:
            k = 4 if nal[:4] == b"\x00\x00\x00\x01" else 3
            if len(nal) <= k + 1:
                continue
            t = nal[k] & 0x1F
            if t == 7:
                self.sps = nal
                continue
            if t == 8:
                self.pps = nal
                continue
            if t in (1, 5):
                first = bool(nal[k + 1] & 0x80)
                if first and cur_vcl:
                    aus.append(cur_au)
                    cur_au, cur_vcl = [], False
                cur_au.append((t, nal))
                cur_vcl = True
            elif t in (6, 9):
                if cur_vcl:
                    aus.append(cur_au)
                    cur_au, cur_vcl = [], False
                cur_au.append((t, nal))
        if cur_vcl:
            aus.append(cur_au)
        if self.sps and self.pps:
            self.sps_pps = self.sps + self.pps
        for au in aus:
            types = {t for t, _ in au}
            key = 5 in types
            data = b"".join(n for _, n in au)
            self.publish(data, key)

    def publish(self, data, key):
        if key and self.sps_pps:
            data = self.sps_pps + data
        msg = (b"\x01" if key else b"\x00") + data
        with self.lock:
            self.last_msg = msg
            self.frames += 1
            self.bytes += len(data)
            self.last_frame = time.time()
            if key:
                self.gop = [msg]
                self.last_key_msg = msg
                self.last_key_t = time.time()
            elif self.gop:
                if len(self.gop) < 300:
                    self.gop.append(msg)
            clients = list(self.clients)
        for c in clients:
            c.offer(msg, key)

    def want_key(self):
        with self.lock:
            fresh = bool(self.last_key_t) and (time.time() - self.last_key_t) < 1.0
            if fresh and self.gop:
                return
        restart_source("viewer wants keyframe")

    def add(self, c):
        with self.lock:
            self.clients.add(c)
            c.have_key = False

    def remove(self, c):
        with self.lock:
            self.clients.discard(c)


hub = Hub()
sources = {"proc": None, "ctrl": None, "pushed": False}
ctrl_lock = threading.Lock()


def feed(read, stop_check):
    buf = b""
    while not stop_check():
        d = read(0.02)
        if d is None:
            if buf and len(buf) > 4:
                nals, rest = Hub.split(buf)
                if rest and b"\x00\x00\x01" in rest[:5]:
                    hub.push_nals(nals + [rest])
                    buf = b""
            continue
        if not d:
            return
        buf += d
        nals, buf = Hub.split(buf)
        hub.push_nals(nals)


# ---------------------------------------------------------------- scrcpy source
def start_scrcpy():
    if not os.path.exists(SCRCPY_JAR):
        raise RuntimeError("scrcpy-server jar missing")
    L = cur()
    if not sources["pushed"]:
        adb("push", SCRCPY_JAR, "/data/local/tmp/scrcpy-server.jar", timeout=60)
        sources["pushed"] = True
    try:
        adb("shell", "input", "keyevent", "224", timeout=5)
    except Exception:
        pass
    adb("shell", "pkill", "-f", "com.genymobile.scrcpy.Server", timeout=5)
    adb("forward", "--remove", f"tcp:{SCRCPY_PORT}", timeout=5)
    REP = "repeat-previous-frame-after:long=200000"
    opts = f"i-frame-interval:int={L['gop']},profile:int=1,level:int=512,{REP}"
    cmd = [ADB, "shell",
           "CLASSPATH=/data/local/tmp/scrcpy-server.jar", "app_process", "/",
           "com.genymobile.scrcpy.Server",
           SCRCPY_VERSION, "log_level=info", "tunnel_forward=true",
           "audio=false", "control=true", "raw_stream=true",
           "cleanup=false", "stay_awake=true", "power_off_on_close=false",
           f"max_size={L['size']}", f"video_bit_rate={L['bps']}",
           f"max_fps={L['fps']}", "video_codec=h264",
           "video_codec_options=" + opts]
    log("scrcpy cmd:", " ".join(cmd[1:]))
    logf = open("/tmp/scrcpy.log", "ab", buffering=0)
    proc = subprocess.Popen(cmd, stdout=logf, stderr=subprocess.STDOUT)
    sources["proc"] = proc
    adb("forward", f"tcp:{SCRCPY_PORT}", "localabstract:scrcpy", timeout=10)
    deadline = time.time() + 25
    vs = cs = None
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("scrcpy server exited rc=%s" % proc.returncode)
        try:
            vs = socket.create_connection(("127.0.0.1", SCRCPY_PORT), timeout=3)
            cs = socket.create_connection(("127.0.0.1", SCRCPY_PORT), timeout=3)
            vs.settimeout(2)
            first = vs.recv(65536)
            if first:
                return proc, vs, cs, first
        except (OSError, socket.timeout):
            pass
        for s in (vs, cs):
            try:
                s and s.close()
            except Exception:
                pass
        vs = cs = None
        time.sleep(0.4)
    raise RuntimeError("no video from scrcpy within 25s")


def run_scrcpy_stream(proc, vs, cs, first):
    log("scrcpy video connected")
    with ctrl_lock:
        sources["ctrl"] = cs
    cs.settimeout(None)

    def drain():
        try:
            while cs.recv(4096):
                pass
        except Exception:
            pass
    threading.Thread(target=drain, daemon=True).start()
    hub.source, hub.err = "scrcpy", ""
    q = [first]

    def read(t):
        if q:
            return q.pop()
        r, _, _ = select.select([vs], [], [], t)
        if not r:
            return None
        return vs.recv(65536)
    feed(read, lambda: proc.poll() is not None)
    with ctrl_lock:
        sources["ctrl"] = None
    for s in (vs, cs):
        try:
            s.close()
        except Exception:
            pass
    try:
        proc.kill()
    except Exception:
        pass


# ---------------------------------------------------------------- screenrecord fallback
def run_screenrecord_stream():
    while not hub.restarting:
        refresh_size()
        w, h = dev["pw"] or 1080, dev["ph"] or 1920
        L = cur()
        s = L["size"] / max(w, h)
        if s > 1:
            s = 1
        sw, sh = max(16, round(w * s / 8) * 8), max(16, round(h * s / 8) * 8)
        cmd = [ADB, "exec-out", "screenrecord", "--output-format=h264",
               f"--size={sw}x{sh}", f"--bit-rate={L['bps']}",
               "--time-limit=180", "-"]
        log("screenrecord:", " ".join(cmd[1:]))
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0)
        sources["proc"] = proc
        fd = proc.stdout.fileno()
        hub.source, hub.err = "screenrecord", ""

        def read(t):
            r, _, _ = select.select([fd], [], [], t)
            if not r:
                return None
            return os.read(fd, 65536)
        feed(read, lambda: proc.poll() is not None)
        try:
            proc.kill()
        except Exception:
            pass


def source_loop():
    bad = {}
    while True:
        did = False
        if not device_present():
            hub.err = "device lost"
            hub.source = "none"
            time.sleep(5)
            continue
        for name in ("scrcpy", "screenrecord"):
            if bad.get(name, 0) >= 3:
                continue
            try:
                t0 = time.time()
                hub.restarting = False
                if name == "scrcpy":
                    proc, vs, cs, first = start_scrcpy()
                    hub.reset()
                    run_scrcpy_stream(proc, vs, cs, first)
                    if hub.restarting:
                        did = True
                        break
                    ok = time.time() - t0 > 20
                else:
                    run_screenrecord_stream()
                    ok = True
                if ok:
                    bad[name] = 0
                    did = True
                    break
                bad[name] = bad.get(name, 0) + 1
                log(name, "ended quickly, failures:", bad[name])
            except Exception as e:
                bad[name] = bad.get(name, 0) + 1
                hub.err = f"{name}: {str(e)[:150]}"
                log(name, "failed:", e)
        if not did:
            time.sleep(2)


def restart_source(why=""):
    log("restart video source:", why)
    hub.restarts += 1
    hub.restarting = True
    hub.reset()
    cs = sources.get("ctrl")
    try:
        cs and cs.close()
    except Exception:
        pass
    p = sources.get("proc")
    try:
        p and p.kill()
    except Exception:
        pass


# ---------------------------------------------------------------- codec string
def codec_string():
    b = hub.sps
    if not b:
        return "avc1.42E01E"
    k = 4 if b[:4] == b"\x00\x00\x00\x01" else 3
    if len(b) < k + 4:
        return "avc1.42E01E"
    profile, constraints, level = b[k + 1], b[k + 2], b[k + 3]
    return f"avc1.{profile:02X}{constraints:02X}{level:02X}"


def video_size():
    b = hub.sps
    if not b:
        return 0, 0
    try:
        k = 4 if b[:4] == b"\x00\x00\x00\x01" else 3
        s = b[k + 1:]
        rbsp = bytearray()
        z = 0
        for c in s:
            if z >= 2 and c == 3:
                z = 0
                continue
            z = z + 1 if c == 0 else 0
            rbsp.append(c)
        bits = "".join(f"{x:08b}" for x in rbsp)
        pos = [0]

        def u(n):
            v = 0
            for _ in range(n):
                v = (v << 1) | int(bits[pos[0]])
                pos[0] += 1
            return v

        def ue():
            z = 0
            while u(1) == 0:
                z += 1
                if z > 31:
                    return 0
            return (1 << z) - 1 + (u(z) if z else 0)

        def se():
            v = ue()
            return (v + 1) // 2 if v & 1 else -(v // 2)

        u(24)  # profile, constraints, level
        ue()   # seq_parameter_set_id
        # assume baseline profile -> no chroma_format_idc
        ue()   # log2_max_frame_num_minus4
        pt = ue()
        if pt == 0:
            ue()
        elif pt == 1:
            u(1); se(); se()
            for _ in range(ue()):
                se()
        ue()   # max_num_ref_frames
        u(1)   # gaps_in_frame_num_value_allowed
        wm = ue() + 1
        hm = ue() + 1
        fo = u(1)
        if not fo:
            u(1)
        u(1)
        # crop
        cl = cr = ct = cb = 0
        if u(1):
            cl, cr, ct, cb = ue(), ue(), ue(), ue()
        cux = 2
        cuy = 2 * (2 - fo)
        return wm * 16 - cux * (cl + cr), (2 - fo) * hm * 16 - cuy * (ct + cb)
    except Exception:
        return 0, 0


# ---------------------------------------------------------------- scrcpy control
KEYCODES = {"back": 4, "home": 3, "recents": 187, "enter": 66, "del": 67,
            "power": 26, "up": 19, "down": 20, "left": 21, "right": 22,
            "vol_up": 24, "vol_down": 25, "notif": 83}


def ctrl_send(data):
    with ctrl_lock:
        s = sources["ctrl"]
        if not s:
            return False
        try:
            s.sendall(data)
            return True
        except Exception as e:
            log("ctrl error:", e)
            sources["ctrl"] = None
            return False


def scrcpy_touch(action, fx, fy, vw, vh, pid=0):
    if not vw or not vh:
        return False
    x = int(min(max(fx, 0.0), 1.0) * (vw - 1))
    y = int(min(max(fy, 0.0), 1.0) * (vh - 1))
    pressure = 0 if action == 1 else 0xFFFF
    return ctrl_send(struct.pack(
        ">BBqiiHHHII", 2, action,
        (-2 if pid == 0 else -3),
        x, y, vw, vh, pressure, 0, 0 if action == 1 else 1))


def scrcpy_key(code):
    ok = ctrl_send(struct.pack(">BBiii", 0, 0, code, 0, 0))
    ok = ctrl_send(struct.pack(">BBiii", 0, 1, code, 0, 0)) and ok
    return ok


def scrcpy_text(text):
    b = text.encode("utf-8")
    return ctrl_send(b"\x01" + struct.pack(">I", len(b)) + b)


# ---------------------------------------------------------------- input helpers
def px_phys(fx, fy):
    if not dev["pw"]:
        refresh_size()
    w, h = dev["pw"], dev["ph"]
    if not w:
        raise RuntimeError("no screen size")
    fx = min(max(float(fx), 0.0), 1.0)
    fy = min(max(float(fy), 0.0), 1.0)
    return str(min(w - 1, round(fx * w))), str(min(h - 1, round(fy * h)))


def adb_tap(fx, fy):
    x, y = px_phys(fx, fy)
    adb("shell", "input", "tap", x, y)


def adb_swipe(fx1, fy1, fx2, fy2, ms):
    x1, y1 = px_phys(fx1, fy1)
    x2, y2 = px_phys(fx2, fy2)
    adb("shell", "input", "swipe", x1, y1, x2, y2, str(int(min(max(ms, 50), 3000))))


touch_state = {"down": None}


def handle_touch(a, fx, fy, vw, vh, pid=0):
    if vw > 0 and vh > 0 and scrcpy_touch(a, fx, fy, vw, vh, pid):
        return "scrcpy"
    if a == 0:
        touch_state["down"] = (fx, fy, time.time())
    elif a == 1 and touch_state["down"]:
        x0, y0, t0 = touch_state["down"]
        touch_state["down"] = None
        ms = (time.time() - t0) * 1000
        if abs(fx - x0) + abs(fy - y0) < 0.015:
            adb_tap(fx, fy)
        else:
            adb_swipe(x0, y0, fx, fy, max(100, min(ms, 1000)))
    return "adb"


def do_key(name):
    code = KEYCODES.get(name)
    if code is None:
        raise ValueError("unknown key: " + name)
    if not scrcpy_key(code):
        adb("shell", "input", "keyevent", str(code))


def do_text(text):
    if not scrcpy_text(text):
        enc = text.replace(" ", "%s")
        adb("shell", "input", "text", enc)


# ---------------------------------------------------------------- websocket
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class WSClient:
    MAX_Q = 30

    def __init__(self, sock):
        self.sock = sock
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 128 * 1024)
        except Exception:
            pass
        self.cv = threading.Condition()
        self.q = collections.deque()
        self.have_key = False
        self.alive = True
        self.wlock = threading.Lock()
        self.drops = 0

    def need_key(self):
        with self.cv:
            self.q.clear()
            self.have_key = False

    def offer(self, msg, key):
        if not self.alive:
            return
        with self.cv:
            if not self.have_key:
                if not key:
                    return
                self.have_key = True
            if len(self.q) > self.MAX_Q:
                self.q.clear()
                self.drops += 1
                self.have_key = False
                if not key:
                    return
                self.have_key = True
            self.q.append(msg)
            self.cv.notify()

    def preload(self, msgs):
        with self.cv:
            for m in msgs:
                self.q.append(m)
            self.have_key = bool(msgs)
            self.cv.notify()

    def send_frame(self, op, payload):
        n = len(payload)
        if n < 126:
            head = struct.pack(">BB", 0x80 | op, n)
        elif n < 65536:
            head = struct.pack(">BBH", 0x80 | op, 126, n)
        else:
            head = struct.pack(">BBQ", 0x80 | op, 127, n)
        with self.wlock:
            self.sock.sendall(head + payload)

    def recv_exact(self, n):
        b = b""
        while len(b) < n:
            c = self.sock.recv(n - len(b))
            if not c:
                raise EOFError
            b += c
        return b

    def recv_frame(self):
        b1, b2 = self.recv_exact(2)
        op = b1 & 0x0F
        n = b2 & 0x7F
        if n == 126:
            n = struct.unpack(">H", self.recv_exact(2))[0]
        elif n == 127:
            n = struct.unpack(">Q", self.recv_exact(8))[0]
        mask = self.recv_exact(4) if b2 & 0x80 else None
        data = self.recv_exact(n) if n else b""
        if mask:
            data = bytes(c ^ mask[i & 3] for i, c in enumerate(data)) if n < 4096 else \
                bytes(a ^ b for a, b in zip(data, (mask * (n // 4 + 1))[:n]))
        return op, data

    def sender(self):
        try:
            while self.alive:
                with self.cv:
                    if not self.q:
                        self.cv.wait(2)
                    item = self.q.popleft() if self.q else None
                if item is None:
                    self.send_frame(0x9, b"")
                    self.send_frame(0x1, b'{"t":"hb"}')
                    continue
                self.send_frame(0x2, item)
        except Exception:
            pass
        self.alive = False
        with self.cv:
            self.cv.notify_all()


def run_ws(h):
    key = h.headers.get("Sec-WebSocket-Key", "")
    acc = base64.b64encode(hashlib.sha1((key + WS_GUID).encode()).digest()).decode()
    h.send_response(101, "Switching Protocols")
    h.send_header("Upgrade", "websocket")
    h.send_header("Connection", "Upgrade")
    h.send_header("Sec-WebSocket-Accept", acc)
    h.end_headers()
    h.wfile.flush()
    h.close_connection = True
    sock = h.connection
    sock.settimeout(None)
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except Exception:
        pass
    c = WSClient(sock)
    w, hh = video_size()
    if not w:
        w, hh = dev["pw"] or 0, dev["ph"] or 0
    hello = {"t": "hello", "codec": codec_string(), "w": w, "h": hh,
             "source": hub.source, "v": 1}
    c.send_frame(0x1, json.dumps(hello).encode())
    with hub.lock:
        gop = list(hub.gop)
        hub.clients.add(c)
    c.have_key = False
    wake_screen()
    if not gop:
        threading.Thread(target=hub.want_key, daemon=True).start()
    threading.Thread(target=c.sender, daemon=True).start()
    log("ws client connected, clients=", len(hub.clients))
    try:
        while c.alive:
            op, data = c.recv_frame()
            if op == 0x8:
                break
            if op == 0x9:
                c.send_frame(0xA, data)
            elif op == 0x2:
                if len(data) >= 9:
                    a, fx, fy, w2, h2 = struct.unpack(">BHHHH", data[:9])
                    pid = data[9] if len(data) == 10 else 0
                    vw, vh = video_size()
                    if vw and vh:
                        w2, h2 = vw, vh
                    threading.Thread(
                        target=handle_touch,
                        args=(a, fx / 65535, fy / 65535, w2, h2, pid),
                        daemon=True).start()
            elif op == 0x1:
                try:
                    d = json.loads(data.decode())
                    t = d.get("t")
                    if t == "ping":
                        c.send_frame(0x1, json.dumps({"t": "pong"}).encode())
                    elif t == "key":
                        if d.get("name"):
                            do_key(d["name"])
                        else:
                            c.need_key()
                            hub.want_key()
                    elif t == "text":
                        threading.Thread(target=do_text, args=(d.get("text", ""),),
                                         daemon=True).start()
                except Exception as e:
                    log("ws cmd error:", e)
    except Exception:
        pass
    c.alive = False
    with c.cv:
        c.cv.notify_all()
    hub.remove(c)
    log("ws client left")


# ---------------------------------------------------------------- HTTP
PAGE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "viewer.html")
shot_cache = {"t": 0.0, "jpg": b"", "png": b""}
shot_lock = threading.Lock()


def shot(fmt="png", w=240, q=30):
    with shot_lock:
        if shot_cache["png"] and time.time() - shot_cache["t"] < 0.12:
            png = shot_cache["png"]
        else:
            png = adb("exec-out", "screencap", "-p", binary=True, timeout=20)
            if len(png) < 100 or png[:4] != b"\x89PNG":
                raise RuntimeError("screencap failed")
            shot_cache["png"] = png
            shot_cache["t"] = time.time()
            shot_cache["jpg"] = b""
    if fmt == "png" or not Image:
        return png, "image/png"
    with shot_lock:
        if shot_cache["jpg"] and shot_cache.get("jpg_w") == w:
            return shot_cache["jpg"], "image/jpeg"
    im = Image.open(io.BytesIO(png)).convert("RGB")
    if im.width > w:
        im = im.resize((w, max(1, round(im.height * w / im.width))))
    buf = io.BytesIO()
    im.save(buf, "JPEG", quality=q)
    data = buf.getvalue()
    with shot_lock:
        shot_cache["jpg"] = data
        shot_cache["jpg_w"] = w
    return data, "image/jpeg"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def _send(self, code, ctype, body, extra=None):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        if extra:
            for k, v in extra.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urlparse(self.path)
        p = u.path
        qs = parse_qs(u.query)
        if p == "/ws" and self.headers.get("Upgrade", "").lower() == "websocket":
            run_ws(self)
            return
        if p == "/" or p == "/index.html":
            try:
                body = open(PAGE_PATH, "rb").read()
            except Exception:
                body = b"<h1>viewer.html missing</h1>"
            self._send(200, "text/html; charset=utf-8", body)
            return
        if p == "/api/health":
            w, h = video_size()
            self._send(200, "application/json",
                       json.dumps({"ok": True, "source": hub.source,
                                   "w": w or dev["pw"], "h": h or dev["ph"]}).encode())
            return
        if p == "/api/state":
            w, h = video_size()
            body = {"source": hub.source, "frames": hub.frames,
                    "clients": len(hub.clients), "w": w or dev["pw"],
                    "h": h or dev["ph"], "codec": codec_string(),
                    "restarts": hub.restarts, "err": hub.err}
            self._send(200, "application/json", json.dumps(body).encode())
            return
        if p == "/api/shot":
            fmt = qs.get("fmt", ["png"])[0]
            w = int(qs.get("w", ["240"])[0])
            q = int(qs.get("q", ["30"])[0])
            try:
                data, mime = shot(fmt, w, q)
                extra = None
                if fmt != "jpg":
                    extra = {"Content-Disposition": 'attachment; filename="shot.png"'}
                self._send(200, mime, data, extra)
            except Exception as e:
                self._send(500, "text/plain", f"shot failed: {e}".encode())
            return
        self._send(404, "text/plain", b"not found")

    def do_POST(self):
        u = urlparse(self.path)
        p = u.path
        n = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(n) if n else b""
        try:
            d = json.loads(raw.decode()) if raw else {}
        except Exception:
            d = {}
        try:
            if p == "/api/touch":
                via = handle_touch(int(d.get("a", 0)),
                                   float(d.get("fx", 0)),
                                   float(d.get("fy", 0)),
                                   int(d.get("w", 0)),
                                   int(d.get("h", 0)),
                                   int(d.get("pid", 0)))
                self._send(200, "application/json", json.dumps({"via": via}).encode())
                return
            if p == "/api/key":
                do_key(str(d.get("name", "")))
                self._send(200, "application/json", b'{"ok":true}')
                return
            if p == "/api/text":
                do_text(str(d.get("text", "")))
                self._send(200, "application/json", b'{"ok":true}')
                return
        except Exception as e:
            self._send(500, "text/plain", str(e).encode())
            return
        self._send(404, "text/plain", b"not found")


def main():
    refresh_size()
    threading.Thread(target=source_loop, daemon=True).start()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    log(f"phone_server listening on :{PORT}")
    srv.serve_forever()


if __name__ == "__main__":
    main()