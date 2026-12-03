"""Serve only public dashboard files. Proxy the public feed to avoid browser CORS."""
from functools import partial
from http.server import SimpleHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
import threading,time
from urllib.parse import urlsplit
from live import refresh,ROOT
lock=threading.Lock()
last_attempt=0.0
class Handler(SimpleHTTPRequestHandler):
    def do_GET(self):
        global last_attempt
        if urlsplit(self.path).path=="/data/live.json":
            with lock:
                if time.monotonic()-last_attempt>240:
                    last_attempt=time.monotonic()
                    try:refresh()
                    except Exception as e:print("Upstream unavailable",type(e).__name__,flush=True)
        super().do_GET()
if __name__=="__main__":
    print("Open http://127.0.0.1:8765/ . Press Ctrl+C to stop.",flush=True)
    ThreadingHTTPServer(("127.0.0.1",8765),partial(Handler,directory=str(ROOT/"docs"))).serve_forever()

