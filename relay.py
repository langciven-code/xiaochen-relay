"""
小宸联机云中继 v2.1 — 批 6b
  在 v2 基础上让 /app 路由读取 pwa.html 文件返回
"""
import asyncio
import json
import os
import time
import logging
import http
import sqlite3
from collections import defaultdict, deque
from urllib.parse import parse_qs, urlparse
from pathlib import Path
import websockets

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(message)s')
log = logging.getLogger("relay")

PORT = int(os.environ.get("PORT", "8765"))
ROOM_SECRET = os.environ.get("ROOM_SECRET", "xiaochen_langchen_xiaoling_7_31_2026")
DB_PATH = os.environ.get("DATABASE_PATH", "/tmp/xiaochen_history.db")
PWA_PATH = Path(__file__).parent / "pwa.html"

ROOMS = defaultdict(lambda: defaultdict(list))
OFFLINE_QUEUE = defaultdict(lambda: defaultdict(lambda: deque(maxlen=1000)))

EPHEMERAL_TYPES = {"ping", "pong", "hello", "hello_ack", "peer_online", "peer_offline"}


def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            room TEXT NOT NULL,
            sender TEXT NOT NULL,
            type TEXT NOT NULL,
            payload TEXT,
            ts REAL NOT NULL
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_room_ts ON messages(room, ts DESC)")
    conn.commit()
    conn.close()
    log.info(f"DB ready at {DB_PATH}")


def store_message(room, sender, mtype, payload):
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.execute(
            "INSERT INTO messages (room, sender, type, payload, ts) VALUES (?, ?, ?, ?, ?)",
            (room, sender, mtype, json.dumps(payload, ensure_ascii=False), time.time()),
        )
        conn.commit()
        conn.close()
    except Exception as e:
        log.warning(f"store_message fail: {e}")


def fetch_history(room, limit=200, before_ts=None):
    try:
        conn = sqlite3.connect(DB_PATH)
        if before_ts:
            rows = conn.execute(
                "SELECT id, sender, type, payload, ts FROM messages "
                "WHERE room=? AND ts<? ORDER BY ts DESC LIMIT ?",
                (room, before_ts, limit),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT id, sender, type, payload, ts FROM messages "
                "WHERE room=? ORDER BY ts DESC LIMIT ?",
                (room, limit),
            ).fetchall()
        conn.close()
        return [
            {"id": r[0], "sender": r[1], "type": r[2],
             "payload": json.loads(r[3]) if r[3] else {}, "ts": r[4]}
            for r in rows
        ]
    except Exception as e:
        log.warning(f"fetch_history fail: {e}")
        return []


def http_resp(status, body, ctype="text/plain; charset=utf-8"):
    return (status, [("Content-Type", ctype)], body.encode("utf-8") if isinstance(body, str) else body)


async def process_request(path, request_headers):
    if path in ("/health", "/healthz"):
        return http_resp(http.HTTPStatus.OK, "xiaochen-relay v2.1 alive\n")

    if path.startswith("/history/"):
        try:
            u = urlparse(path)
            parts = u.path.split("/")
            room = parts[2] if len(parts) > 2 else ""
            q = parse_qs(u.query)
            secret = (q.get("secret") or [""])[0]
            if secret != ROOM_SECRET:
                return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            limit = min(int((q.get("limit") or ["200"])[0]), 500)
            before = float((q.get("before") or ["0"])[0]) or None
            history = fetch_history(room, limit, before)
            return http_resp(
                http.HTTPStatus.OK,
                json.dumps(history, ensure_ascii=False),
                "application/json; charset=utf-8",
            )
        except Exception as e:
            return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")

    if path.startswith("/status/"):
        try:
            u = urlparse(path)
            parts = u.path.split("/")
            room = parts[2] if len(parts) > 2 else ""
            q = parse_qs(u.query)
            secret = (q.get("secret") or [""])[0]
            if secret != ROOM_SECRET:
                return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            online = {cid: len(wss) for cid, wss in ROOMS[room].items() if wss}
            return http_resp(
                http.HTTPStatus.OK,
                json.dumps({"online": online, "ts": time.time()}, ensure_ascii=False),
                "application/json; charset=utf-8",
            )
        except Exception as e:
            return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")

    if path in ("/app", "/app/"):
        if PWA_PATH.exists():
            try:
                html = PWA_PATH.read_text(encoding="utf-8")
                return http_resp(http.HTTPStatus.OK, html, "text/html; charset=utf-8")
            except Exception as e:
                return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"read fail: {e}\n")
        placeholder = "<!DOCTYPE html><html><body><h1>pwa.html not found</h1></body></html>"
        return http_resp(http.HTTPStatus.OK, placeholder, "text/html; charset=utf-8")

    return None


async def broadcast(room, msg, exclude_cid=None):
    data = json.dumps(msg, ensure_ascii=False)
    for cid, ws_list in list(ROOMS[room].items()):
        if cid == exclude_cid:
            continue
        dead = []
        for ws in ws_list:
            try:
                await ws.send(data)
            except Exception:
                dead.append(ws)
        for w in dead:
            if w in ROOMS[room].get(cid, []):
                ROOMS[room][cid].remove(w)


async def send_to(room, target_cid, msg):
    data = json.dumps(msg, ensure_ascii=False)
    sent = False
    ws_list = ROOMS[room].get(target_cid, [])
    dead = []
    for ws in ws_list:
        try:
            await ws.send(data)
            sent = True
        except Exception:
            dead.append(ws)
    for ws in dead:
        if ws in ROOMS[room].get(target_cid, []):
            ROOMS[room][target_cid].remove(ws)
    if not sent:
        OFFLINE_QUEUE[room][target_cid].append(msg)
    return sent


async def handler(ws, path=None):
    try:
        hello_raw = await asyncio.wait_for(ws.recv(), timeout=10)
        hello = json.loads(hello_raw)
        if hello.get("type") != "hello":
            await ws.close(code=4000); return
        if hello.get("secret") != ROOM_SECRET:
            await ws.close(code=4001); return
        room = str(hello.get("room", "default"))
        client_id = str(hello.get("from", ""))
        if not client_id:
            await ws.close(code=4003); return
    except Exception as e:
        log.warning(f"handshake fail: {e}")
        try: await ws.close(code=4002)
        except: pass
        return

    ROOMS[room][client_id].append(ws)
    conn_count = len(ROOMS[room][client_id])
    log.info(f"[{room}] + {client_id} (conn {conn_count})   cids={list(ROOMS[room].keys())}")

    try:
        await ws.send(json.dumps({
            "type": "hello_ack", "room": room, "you": client_id,
            "peers": [c for c in ROOMS[room].keys() if c != client_id and ROOMS[room][c]],
            "ts": time.time(),
        }, ensure_ascii=False))
    except Exception: pass

    first_conn = (conn_count == 1)
    if first_conn:
        await broadcast(room, {"type":"peer_online","from":client_id,"ts":time.time()}, exclude_cid=client_id)

    pending = OFFLINE_QUEUE[room][client_id]
    while pending:
        item = pending.popleft()
        try: await ws.send(json.dumps(item, ensure_ascii=False))
        except:
            pending.appendleft(item); break

    try:
        async for raw in ws:
            try: msg = json.loads(raw)
            except: continue
            msg["from"] = client_id
            msg["ts"] = time.time()
            t = msg.get("type", "")
            if t == "ping":
                try: await ws.send(json.dumps({"type":"pong","ts":time.time()}))
                except: break
                continue
            if t and t not in EPHEMERAL_TYPES:
                store_message(room, client_id, t, msg)
            to = msg.get("to", "*")
            if to == "*":
                await broadcast(room, msg, exclude_cid=client_id)
            else:
                await send_to(room, to, msg)
    except websockets.ConnectionClosed: pass
    except Exception as e: log.warning(f"[{room}] {client_id} err: {e}")
    finally:
        if ws in ROOMS[room].get(client_id, []):
            ROOMS[room][client_id].remove(ws)
        remaining = len(ROOMS[room].get(client_id, []))
        log.info(f"[{room}] - {client_id} (remain {remaining})")
        if remaining == 0:
            await broadcast(room, {"type":"peer_offline","from":client_id,"ts":time.time()}, exclude_cid=client_id)


async def main():
    init_db()
    log.info(f"xiaochen-relay v2.1 on 0.0.0.0:{PORT}   pwa={PWA_PATH.exists()}")
    async with websockets.serve(
        handler, "0.0.0.0", PORT,
        process_request=process_request,
        ping_interval=30, ping_timeout=60,
        max_size=2*1024*1024,
    ):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
