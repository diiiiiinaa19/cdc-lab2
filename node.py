import json
import os
import time
import uuid
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport = 0

vector_clock = {
    "node-a": 0,
    "node-b": 0,
    "node-c": 0
}

messages = []
seen_ids = set()
pending = []

store = {}
store_counters = {}

lock = threading.Lock()


# PART 3: CAUSAL ORDER

def get_seen_counts():
    counts = {}

    for message in messages:
        sender = message["from"]
        counts[sender] = counts.get(sender, 0) + 1

    return counts


def dependencies_are_ready(dependencies):
    counts = get_seen_counts()

    for node, required in dependencies.items():
        if counts.get(node, 0) < required:
            return False

    return True


def process_pending():
    global lamport, vector_clock

    changed = True

    while changed:
        changed = False

        for message in list(pending):
            dependencies = message.get("seen", {})

            if dependencies_are_ready(dependencies):
                lamport = max(lamport, message["lamport"]) + 1

                received_vc = message.get("vc", {})

                for node in vector_clock:
                    vector_clock[node] = max(
                        vector_clock[node],
                        received_vc.get(node, 0)
                    )

                vector_clock[NODE_ID] += 1

                messages.append(message)
                pending.remove(message)
                changed = True


# PART 4: REPLICATED STORE

def is_after(clock_a, clock_b):
    greater = False

    for node in set(clock_a) | set(clock_b):
        a = clock_a.get(node, 0)
        b = clock_b.get(node, 0)

        if a < b:
            return False

        if a > b:
            greater = True

    return greater


def add_version(key, version):
    if key not in store:
        store[key] = []

    incoming_clock = version["vc"]

    store_counters[key] = max(
        store_counters.get(key, 0),
        incoming_clock.get(NODE_ID, 0)
    )

    for existing in store[key]:
        existing_clock = existing["vc"]

        if existing_clock == incoming_clock:
            return

        if is_after(existing_clock, incoming_clock):
            return

    remaining = []

    for existing in store[key]:
        if not is_after(incoming_clock, existing["vc"]):
            remaining.append(existing)

    remaining.append(version)
    store[key] = remaining


def send_store_to_peer(peer, key, version):
    url = f"http://{peer}/kv-receive"

    payload = {
        "key": key,
        "version": version
    }

    data = json.dumps(payload).encode()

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


# PART 1 AND PART 2: MESSAGE REPLICATION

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
                return self.reply(
                    200,
                    {"messages": list(messages)}
                )

        if self.path.startswith("/kv/"):
            key = unquote(self.path[len("/kv/"):])

            with lock:
                versions = list(store.get(key, []))

                return self.reply(
                    200,
                    {"versions": versions}
                )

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
                    "vc": vector_clock.copy(),
                    "seen": get_seen_counts()
                }

                seen_ids.add(message["id"])
                messages.append(message)

                process_pending()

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
                if data["id"] in seen_ids:
                    return self.reply(200, {"ok": True})

                seen_ids.add(data["id"])
                pending.append(data)

                process_pending()

            return self.reply(200, {"ok": True})

        if self.path == "/kv-receive":
            data = self.body()

            with lock:
                add_version(data["key"], data["version"])

            return self.reply(200, {"ok": True})

        if self.path.startswith("/kv/"):
            key = unquote(self.path[len("/kv/"):])
            data = self.body()

            with lock:
                context = data.get("context", {})

                counter = max(
                    store_counters.get(key, 0),
                    context.get(NODE_ID, 0)
                ) + 1

                store_counters[key] = counter

                new_clock = dict(context)
                new_clock[NODE_ID] = counter

                version = {
                    "value": data["value"],
                    "vc": new_clock
                }

                add_version(key, version)

            for peer in PEERS:
                threading.Thread(
                    target=send_store_to_peer,
                    args=(peer, key, version),
                    daemon=True
                ).start()

            return self.reply(200, {"ok": True})

        return self.reply(404, {"error": "not found"})

    def do_PUT(self):
        self.do_POST()

    def log_message(self, *args):
        pass


ThreadingHTTPServer(
    ("0.0.0.0", 8000),
    Handler
).serve_forever()
