#!/usr/bin/env python3
"""Mohamed Craft room-code relay. Python 3.8+, standard library only (no pip install).

Run:  python3 server.py            (listens on $PORT or 8765)
It forwards game packets between a host and the players who typed the host's room code.
It does not read, store or change game data. Rooms live in memory and vanish when the host leaves.

Wire format (WebSocket):
  text JSON  client -> relay : {"t":"host"} | {"t":"join","code":"ABCDE"}
  text JSON  relay -> client : {"t":"hosted","code":"ABCDE"} | {"t":"joined","id":N} | {"t":"peer_in","id":N}
                               | {"t":"peer_out","id":N} | {"t":"error","msg":"..."} | {"t":"host_left"}
  binary     client -> relay : int32 LE target (>0 one peer, 0 everyone else, <0 everyone except -target) + payload
  binary     relay -> client : int32 LE sender id + payload
The host is always id 1, joiners get 2, 3, ...
"""
import asyncio, base64, hashlib, json, os, random, struct, time

GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ"   # no I or O, easy to read out loud
MAX_PLAYERS = 8
MAX_FRAME = 8 * 1024 * 1024
rooms = {}


class Client:
    def __init__(self, reader, writer):
        self.reader, self.writer = reader, writer
        self.room = None
        self.id = 0
        self.alive = True

    async def send_frame(self, opcode, payload):
        n = len(payload)
        head = bytes([0x80 | opcode])
        if n < 126:
            head += bytes([n])
        elif n < 65536:
            head += bytes([126]) + struct.pack(">H", n)
        else:
            head += bytes([127]) + struct.pack(">Q", n)
        try:
            self.writer.write(head + payload)
            await self.writer.drain()
        except Exception:
            self.alive = False

    async def send_json(self, obj):
        await self.send_frame(1, json.dumps(obj).encode())

    async def send_bin(self, sender, payload):
        await self.send_frame(2, struct.pack("<i", sender) + payload)


async def read_frame(reader):
    """Return (opcode, payload) of one complete message (joins fragments)."""
    data = b""
    first_op = None
    while True:
        h = await reader.readexactly(2)
        fin, op = h[0] & 0x80, h[0] & 0x0F
        masked, ln = h[1] & 0x80, h[1] & 0x7F
        if ln == 126:
            ln = struct.unpack(">H", await reader.readexactly(2))[0]
        elif ln == 127:
            ln = struct.unpack(">Q", await reader.readexactly(8))[0]
        if ln > MAX_FRAME:
            raise ValueError("frame too big")
        mask = await reader.readexactly(4) if masked else b""
        payload = await reader.readexactly(ln) if ln else b""
        if masked:
            payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload)) if ln < 512 else _unmask(payload, mask)
        if op >= 8:          # control frame
            return op, payload
        if first_op is None:
            first_op = op
        data += payload
        if fin:
            return first_op, data


def _unmask(payload, mask):
    n = len(payload)
    key = (mask * (n // 4 + 1))[:n]
    return (int.from_bytes(payload, "little") ^ int.from_bytes(key, "little")).to_bytes(n, "little")


def new_code():
    for _ in range(1000):
        c = "".join(random.choice(ALPHABET) for _ in range(5))
        if c not in rooms:
            return c
    raise RuntimeError("no free code")


async def handle(reader, writer):
    c = Client(reader, writer)
    try:
        req = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 10)
        lines = req.decode("latin1").split("\r\n")
        hdr = {}
        for ln in lines[1:]:
            if ":" in ln:
                k, v = ln.split(":", 1)
                hdr[k.strip().lower()] = v.strip()
        key = hdr.get("sec-websocket-key")
        if not key or "websocket" not in hdr.get("upgrade", "").lower():
            body = b"Mohamed Craft relay is running. Rooms: %d\n" % len(rooms)
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: %d\r\nConnection: close\r\n\r\n" % len(body) + body)
            await writer.drain()
            return
        acc = base64.b64encode(hashlib.sha1(key.encode() + GUID).digest()).decode()
        writer.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n" % acc).encode())
        await writer.drain()
        while c.alive:
            op, payload = await asyncio.wait_for(read_frame(reader), 120)
            if op == 8:
                break
            if op == 9:
                await c.send_frame(10, payload)
            elif op == 1:
                await on_text(c, payload)
            elif op == 2:
                await on_bin(c, payload)
    except (asyncio.IncompleteReadError, asyncio.TimeoutError, ConnectionError, ValueError, OSError):
        pass
    finally:
        await leave(c)
        try:
            writer.close()
        except Exception:
            pass


async def on_text(c, payload):
    try:
        m = json.loads(payload.decode())
    except Exception:
        return
    if c.room is not None:
        return
    if m.get("t") == "host":
        code = new_code()
        room = {"code": code, "host": c, "peers": {}, "next": 2, "t": time.time()}
        rooms[code] = room
        c.room, c.id = room, 1
        await c.send_json({"t": "hosted", "code": code})
    elif m.get("t") == "join":
        code = str(m.get("code", "")).strip().upper()
        room = rooms.get(code)
        if room is None:
            await c.send_json({"t": "error", "msg": "No room with that code. Check the code and that the host is online."})
            return
        if len(room["peers"]) + 1 >= MAX_PLAYERS:
            await c.send_json({"t": "error", "msg": "Room is full."})
            return
        c.room, c.id = room, room["next"]
        room["next"] += 1
        room["peers"][c.id] = c
        await c.send_json({"t": "joined", "id": c.id})
        await room["host"].send_json({"t": "peer_in", "id": c.id})


async def on_bin(c, payload):
    room = c.room
    if room is None or len(payload) < 4:
        return
    target = struct.unpack("<i", payload[:4])[0]
    body = payload[4:]
    members = {1: room["host"]}
    members.update(room["peers"])
    if target > 0:
        dest = [members[target]] if target in members and target != c.id else []
    elif target == 0:
        dest = [m for i, m in members.items() if i != c.id]
    else:
        dest = [m for i, m in members.items() if i != c.id and i != -target]
    for m in dest:
        await m.send_bin(c.id, body)


async def leave(c):
    room = c.room
    if room is None:
        return
    c.room = None
    if c.id == 1:
        rooms.pop(room["code"], None)
        for p in list(room["peers"].values()):
            await p.send_json({"t": "host_left"})
            p.alive = False
            try:
                p.writer.close()
            except Exception:
                pass
    else:
        room["peers"].pop(c.id, None)
        await room["host"].send_json({"t": "peer_out", "id": c.id})


async def main():
    port = int(os.environ.get("PORT", "8765"))
    srv = await asyncio.start_server(handle, "0.0.0.0", port, limit=2 ** 20)
    print("relay listening on", port, flush=True)
    async with srv:
        await srv.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
