import json
import os
import time
import uuid
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport = 0

vector_clock = {
    "node-a": 0,
    "node-b": 0,
    "node-c": 0
}

messages = []
seen = set()
lock = threading.Lock()


def send_to_peer(peer, message):
    url = f"http://{peer}/receive"
    data = json.dumps(message).encode()

    while True:
        try:
            request = urllib.request.Request(
                url,
                data=data,
                headers={"Content-Type": "application/json"},
                method="POST"
            )

            with urllib.request.urlopen(request, timeout=1) as response:
                if response.status == 200:
                    return

        except Exception:
            time.sleep(0.2)


class Handler(BaseHTTPRequestHandler):

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(length) or b"{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                return self.reply(200, {"messages": list(messages)})

        return self.reply(404, {"error": "not found"})

    def do_POST(self):
        global lamport, vector_clock

        if self.path == "/say":
            data = self.body()

            with lock:
                lamport += 1
                vector_clock[NODE_ID] += 1

                message = {
                    "id": str(uuid.uuid4()),
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": vector_clock.copy()
                }

                seen.add(message["id"])
                messages.append(message)

            for peer in PEERS:
                threading.Thread(
                    target=send_to_peer,
                    args=(peer, message),
                    daemon=True
                ).start()

            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            data = self.body()

            with lock:
                if data["id"] in seen:
                    return self.reply(200, {"ok": True})

                lamport = max(lamport, data["lamport"]) + 1

                received_vc = data.get("vc", {})

                for node in vector_clock:
                    vector_clock[node] = max(
                        vector_clock[node],
                        received_vc.get(node, 0)
                    )

                vector_clock[NODE_ID] += 1

                message = {
                    "id": data["id"],
                    "text": data["text"],
                    "from": data["from"],
                    "lamport": data["lamport"],
                    "vc": received_vc
                }

                seen.add(message["id"])
                messages.append(message)

            return self.reply(200, {"ok": True})

        return self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
