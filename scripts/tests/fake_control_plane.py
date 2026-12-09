"""Test double for the control-plane Worker's POST routes (scripts/tests/run_tests.sh).

Listens on 127.0.0.1 (OS-chosen port, written to <port-file>), records every request as one JSON
line in <log-file> (path, Authorization header, body bytes, row keys), and answers like the Worker:
413 above its 512 KiB body cap, 400 when a probe run repeats a (venue, endpoint, ip) key, else 200.

    python3 -I fake_control_plane.py <log-file> <port-file>
"""

import http.server
import json
import sys

WORKER_MAX_BODY_BYTES = 512 * 1024


class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        record = {"path": self.path, "authorization": self.headers.get("Authorization"), "bytes": len(body)}
        status, response = 200, {"ok": True}
        if len(body) > WORKER_MAX_BODY_BYTES:
            status, response = 413, {"error": "validation_error", "message": "body too large"}
        else:
            doc = json.loads(body)
            if self.path == "/api/probes":
                keys = [[p["venue"], p["endpoint"], p["ip"]] for p in doc["probes"]]
                record.update(run_id=doc["run_id"], keys=keys)
                if len({json.dumps(k) for k in keys}) != len(keys):
                    status, response = 400, {"error": "validation_error", "message": "repeated key"}
                else:
                    response = {"ok": True, "received": len(keys), "inserted": len(keys), "duplicates": 0}
            elif self.path == "/api/experiments":
                runs = doc["runs"]
                record.update(run_ids=[r["run_id"] for r in runs])
                response = {"ok": True, "received": len(runs), "inserted": len(runs), "duplicates": 0}
        with open(LOG_PATH, "a", encoding="utf-8") as log:
            log.write(json.dumps(record) + "\n")
        out = json.dumps(response).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)

    def log_message(self, *_args: object) -> None:
        pass


if __name__ == "__main__":
    LOG_PATH, port_path = sys.argv[1], sys.argv[2]
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    with open(port_path, "w", encoding="utf-8") as port_file:
        port_file.write(str(server.server_address[1]))
    server.serve_forever()
