# Conformance shim: HTTP -> NATS, for resonate-on-nats.
#
# Lets the Resonate conformance harness (https://github.com/imnaseer/resonate-conformance)
# drive resonate-on-nats over its NATS wire:
#
#   1. Start the server:  ./resonate-on-nats dev
#   2. Run this shim:     python test/conformance.py        (NATS_URL, PORT overridable)
#   3. Run the harness:   RESONATE_URL=http://localhost:8003 dotnet run all
#
# Requires: pip install nats-py
#
# Each HTTP envelope is published to resonate.requests.{b64url(origin)} with a
# Resonate-Reply-To inbox header; the reply envelope becomes the HTTP body.
# The harness sends no resonate:origin, so the shim injects "default" (like the
# repo's own CLI). On startup it sends debug.start once: with the debug KV key
# set, timeouts and outbox messages are held in state and fired only by
# debug.tick at the injected logical time, which is what the harness's driven
# clock expects. (debug.reset preserves the key, so once is enough.)
import asyncio
import base64
import json
import os
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import nats

NATS_URL = os.environ.get("NATS_URL", "nats://localhost:4222")
PORT = int(os.environ.get("PORT", "8003"))
ORIGIN = os.environ.get("ORIGIN", "default")
VERSION = "2026-04-01"

loop = asyncio.new_event_loop()
threading.Thread(target=loop.run_forever, daemon=True).start()


def subject(origin):
    return "resonate.requests." + base64.urlsafe_b64encode(origin.encode()).decode().rstrip("=")


class Bridge:
    def __init__(self):
        self.nc = None

    async def connect(self):
        self.nc = await nats.connect(NATS_URL)

    async def send(self, env):
        head = env.setdefault("head", {})
        origin = head.get("resonate:origin") or ORIGIN
        head["resonate:origin"] = origin
        inbox = self.nc.new_inbox()
        sub = await self.nc.subscribe(inbox)
        try:
            await self.nc.publish(
                subject(origin),
                json.dumps(env).encode(),
                headers={"Resonate-Reply-To": inbox},
            )
            msg = await sub.next_msg(timeout=30)
            return json.loads(msg.data)
        finally:
            await sub.unsubscribe()


bridge = Bridge()
asyncio.run_coroutine_threadsafe(bridge.connect(), loop).result(10)

# Enter deterministic debug mode once for the lifetime of the rig.
start_reply = asyncio.run_coroutine_threadsafe(
    bridge.send({"kind": "debug.start",
                 "head": {"corrId": str(uuid.uuid4()), "version": VERSION},
                 "data": {}}), loop).result(30)
print(f"debug.start -> {start_reply.get('head', {}).get('status')}", flush=True)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _read_body(self):
        # .NET's PostAsJsonAsync streams with Transfer-Encoding: chunked and no
        # Content-Length; http.server does not decode that, so do it here.
        if "chunked" in self.headers.get("Transfer-Encoding", "").lower():
            chunks = []
            while True:
                size = int(self.rfile.readline().split(b";")[0], 16)
                if size == 0:
                    while self.rfile.readline() not in (b"\r\n", b"\n", b""):
                        pass
                    return b"".join(chunks)
                chunks.append(self.rfile.read(size))
                self.rfile.readline()  # trailing CRLF after each chunk
        return self.rfile.read(int(self.headers.get("Content-Length", 0)))

    def do_POST(self):
        try:
            env = json.loads(self._read_body().decode())
            reply = asyncio.run_coroutine_threadsafe(bridge.send(env), loop).result(35)
            out, status = json.dumps(reply).encode(), 200
        except Exception as e:  # surface as HTTP 500 -> harness flags it loudly
            out, status = json.dumps(
                {"kind": "error",
                 "head": {"corrId": "", "status": 500, "version": "1"},
                 "data": f"shim/nats error: {e}"}).encode(), 500
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)

    def log_message(self, *args):
        pass


print(f"nats conformance shim listening on :{PORT}", flush=True)
ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
