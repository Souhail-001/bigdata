from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import json
from store import connect, read

HTML = Path(__file__).with_name("index.html")


class Dashboard(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/":
            body, mime = HTML.read_bytes(), "text/html"
        elif self.path == "/api":
            try:
                body, mime = json.dumps(read(session)).encode(), "application/json"
            except Exception as err:
                print(err, flush=True)
                self.send_error(503)
                return
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", mime + "; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    db, session = connect()
    try:
        ThreadingHTTPServer(("0.0.0.0", 8080), Dashboard).serve_forever()
    finally:
        db.shutdown()
