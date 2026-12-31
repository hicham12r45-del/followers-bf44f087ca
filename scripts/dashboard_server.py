#!/usr/bin/env python3
"""
Dashboard server — aggregator in front of N phone servers.

  GET  /                      dashboard.html
  GET  /api/status            {nonce, total, online, phones:[{idx,url,online}]}
  GET  /thumb/N               proxy to phone[N].url/api/shot (4s cache)

Reloads PHONES_JSON on each request so new phones show up without a restart.
Probe results cached 4s so 10 phones don't burn the request budget.
"""
import concurrent.futures as cf
import json
import os
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

PORT = int(os.environ.get("PORT", "8080"))
PHONES_JSON = os.environ.get("PHONES_JSON", "/tmp/phones.json")
NONCE = os.environ.get("NONCE", "")
PAGE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboard.html")


def log(*a):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), *a, flush=True)


phones_cache = {"t": 0.0, "list": []}
phones_lock = threading.Lock()


def get_phones():
    now = time.time()
    with phones_lock:
        if now - phones_cache["t"] < 2.0 and phones_cache["list"]:
            return phones_cache["list"]
        try:
            data = json.load(open(PHONES_JSON))
            data.sort(key=lambda x: x.get("idx", 0))
            phones_cache["list"] = data
            phones_cache["t"] = now
            return data
        except Exception:
            return phones_cache["list"]


def probe(p, timeout=3.0):
    base = p.get("url", "").split("?")[0].rstrip("/")
    if not base:
        return False
    try:
        req = urllib.request.Request(base + "/api/health",
                                     headers={"User-Agent": "followers-dashboard"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status == 200
    except Exception:
        return False


probe_cache = {"t": 0.0, "result": []}
probe_lock = threading.Lock()


def probe_all():
    phones = get_phones()
    if not phones:
        return []
    now = time.time()
    with probe_lock:
        if now - probe_cache["t"] < 4.0 and probe_cache["result"]:
            return probe_cache["result"]
    with cf.ThreadPoolExecutor(max_workers=min(10, len(phones))) as ex:
        results = list(ex.map(probe, phones))
    out = []
    for p, ok in zip(phones, results):
        out.append({
            "idx": p.get("idx"),
            "url": p.get("url", ""),
            "online": bool(ok),
        })
    with probe_lock:
        probe_cache["result"] = out
        probe_cache["t"] = time.time()
    return out


thumb_cache = {}
thumb_lock = threading.Lock()
THUMB_TTL = 4.0


def fetch_thumb(idx):
    with thumb_lock:
        hit = thumb_cache.get(idx)
        if hit and time.time() - hit[0] < THUMB_TTL:
            return hit[1]
    phones = get_phones()
    p = next((x for x in phones if x.get("idx") == idx), None)
    if not p:
        raise FileNotFoundError(f"no phone with idx={idx}")
    base = p["url"].split("?")[0].rstrip("/")
    url = base + "/api/shot?fmt=jpg&w=240&q=30"
    try:
        with urllib.request.urlopen(url, timeout=6) as r:
            data = r.read()
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"phone {idx} shot failed: {e.code}")
    with thumb_lock:
        thumb_cache[idx] = (time.time(), data)
    return data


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
        if p == "/" or p == "/index.html":
            try:
                body = open(PAGE_PATH, "rb").read()
            except Exception:
                body = b"<h1>dashboard.html missing</h1>"
            self._send(200, "text/html; charset=utf-8", body)
            return
        if p == "/api/status":
            try:
                probed = probe_all()
            except Exception as e:
                log("probe error:", e)
                probed = [{"idx": p2.get("idx"), "url": p2.get("url"), "online": False}
                          for p2 in get_phones()]
            online = sum(1 for x in probed if x["online"])
            body = {
                "nonce": NONCE,
                "total": len(probed),
                "online": online,
                "phones": probed,
            }
            self._send(200, "application/json", json.dumps(body).encode())
            return
        if p.startswith("/thumb/"):
            try:
                idx = int(p.split("/")[-1])
                data = fetch_thumb(idx)
                self._send(200, "image/jpeg", data)
            except FileNotFoundError as e:
                self._send(404, "text/plain", str(e).encode())
            except Exception as e:
                self._send(502, "text/plain", str(e).encode())
            return
        self._send(404, "text/plain", b"not found")


def main():
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    log(f"dashboard_server on :{PORT}, reloading {PHONES_JSON} on each request")
    srv.serve_forever()


if __name__ == "__main__":
    main()