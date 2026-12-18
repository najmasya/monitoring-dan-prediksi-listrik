"""Serve the existing worker heartbeat to Prometheus from the same process."""

import runpy
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/metrics":
            self.send_error(404)
            return
        try:
            timestamp = Path("/tmp/healthy").stat().st_mtime
        except FileNotFoundError:
            timestamp = 0
        body = ("# TYPE stream_worker_heartbeat_timestamp_seconds gauge\n"
                f"stream_worker_heartbeat_timestamp_seconds {timestamp}\n").encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    module = sys.argv.pop(1)
    sys.path.insert(0, str(Path.cwd()))
    with ThreadingHTTPServer(("0.0.0.0", 9101), Handler) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            runpy.run_module(module, run_name="__main__", alter_sys=True)
        finally:
            server.shutdown()
