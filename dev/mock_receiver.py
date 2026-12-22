import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock

requests = []
lock = Lock()


class Handler(BaseHTTPRequestHandler):
    def respond(self, status, value):
        body = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            return self.respond(200, {"status": "ok"})
        if self.path == "/requests":
            with lock:
                return self.respond(200, {"requests": list(requests)})
        return self.respond(404, {"error": "not found"})

    def do_POST(self):
        if self.path in ("/fail", "/rate-limit", "/reject"):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
            try:
                payload = json.loads(body)
            except (json.JSONDecodeError, UnicodeDecodeError):
                payload = {"raw": body.decode("utf-8", errors="replace")}

            record = {
                "path": self.path,
                "payload": payload,
                "headers": {
                    key: self.headers.get(key)
                    for key in (
                        "Content-Type",
                        "Idempotency-Key",
                        "X-HookRelay-Signature",
                    )
                    if self.headers.get(key) is not None
                },
            }
            with lock:
                requests.append(record)
            print(json.dumps(record), flush=True)
            if self.path == "/rate-limit":
                return self.respond(429, {"error": "intentional rate limit"})
            if self.path == "/reject" or (
                self.path == "/fail"
                and isinstance(payload, dict)
                and isinstance(payload.get("payload"), dict)
                and payload["payload"].get("dashboard_retry_test") is True
            ):
                return self.respond(422, {"error": "intentional non-retryable test failure"})
            return self.respond(500, {"error": "intentional test failure"})

        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        try:
            payload = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            payload = {"raw": body.decode("utf-8", errors="replace")}

        record = {
            "path": self.path,
            "payload": payload,
            "headers": {
                key: self.headers.get(key)
                for key in (
                    "Content-Type",
                    "Idempotency-Key",
                    "X-HookRelay-Signature",
                )
                if self.headers.get(key) is not None
            },
        }
        with lock:
            requests.append(record)
        print(json.dumps(record), flush=True)
        return self.respond(200, {"received": True})

    def log_message(self, fmt, *args):
        print(fmt % args, flush=True)


ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
