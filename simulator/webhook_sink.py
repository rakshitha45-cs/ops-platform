"""Fake notification service. `python webhook_sink.py` prints notifications.
`python webhook_sink.py --fail` always returns 500 (to demo retry/backoff). Then set WEBHOOK_URL=http://localhost:9000"""
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
FAIL = "--fail" in sys.argv

class H(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("content-length", 0))).decode()
        print("RECEIVED" if not FAIL else "REJECTING (503)", body, flush=True)
        self.send_response(503 if FAIL else 200); self.end_headers()
    def log_message(self, *a): pass

HTTPServer(("0.0.0.0", 9000), H).serve_forever()
