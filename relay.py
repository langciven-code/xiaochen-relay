"""
小宸联机云中继 v2 — 批 6a
升级点:
  1. 允许同 my_id 多连接(桌面 + 手机同时在线)
  2. SQLite 持久化消息历史
  3. HTTP 路由 /history 返回消息历史
  4. HTTP 路由 /app 返回 PWA(批 6b 填充)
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
import websockets

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(message)s')
log = logging.getLogger("relay")

PORT = int(os.environ.get("PORT", "8765"))
ROOM_SECRET = os.environ.get("ROOM_SECRET", "xiaochen_langchen_xiaoling_7_31_2026")
DB_PATH = os.environ.get("DATABASE_PATH", "/tmp/xiaochen_history.db")

# room_id -> {client_id -> [ws, ws, ...]}  同 id 多连接
ROOMS = defaultdict(lambda: defaultdict(list))
# room_id -> {client_id -> deque}  离线消息
OFFLINE_QUEUE = defaultdict(lambda: defaultdict(lambda: deque(maxlen=1000)))

# 不进历史的消息类型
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
            {
                "id": r[0],
                "sender": r[1],
                "type": r[2],
                "payload": json.loads(r[3]) if r[3] else {},
                "ts": r[4],
            }
            for r in rows
        ]
    except Exception as e:
        log.warning(f"fetch_history fail: {e}")
        return []


def http_text(status, body, ctype="text/plain; charset=utf-8"):
    return (status, [("Content-Type", ctype)], body.encode("utf-8") if isinstance(body, str) else body)


async def process_request(path, request_headers):
    """HTTP 路由 — /health, /history, /app, /status"""
    # health
    if path in ("/health", "/healthz"):
        return http_text(http.HTTPStatus.OK, "xiaochen-relay v2 alive\n")

    # /history/{room}?secret=xxx&limit=200&before=1234.56
    if path.startswith("/history/"):
        try:
            u = urlparse(path)
            parts = u.path.split("/")
            room = parts[2] if len(parts) > 2 else ""
            q = parse_qs(u.query)
            secret = (q.get("secret") or [""])[0]
            if secret != ROOM_SECRET:
                return http_text(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            limit = min(int((q.get("limit") or ["200"])[0]), 500)
            before = float((q.get("before") or ["0"])[0]) or None
            history = fetch_history(room, limit, before)
            return http_text(
                http.HTTPStatus.OK,
                json.dumps(history, ensure_ascii=False),
                "application/json; charset=utf-8",
            )
        except Exception as e:
            log.warning(f"history fail: {e}")
            return http_text(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")

    # /status/{room}?secret=xxx — 当前在线情况
    if path.startswith("/status/"):
        try:
            u = urlparse(path)
            parts = u.path.split("/")
            room = parts[2] if len(parts) > 2 else ""
            q = parse_qs(u.query)
            secret = (q.get("secret") or [""])[0]
            if secret != ROOM_SECRET:
                return http_text(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            online = {cid: len(wss) for cid, wss in ROOMS[room].items() if wss}
            return http_text(
                http.HTTPStatus.OK,
                json.dumps({"online": online, "ts": time.time()}, ensure_ascii=False),
                "application/json; charset=utf-8",
            )
        except Exception as e:
            return http_text(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")

    # /app (PWA — 批 6b 会把真实 HTML 放这里)
    if path in ("/app", "/app/"):
        placeholder = (
            "<!DOCTYPE html><html><head><meta charset='utf-8'>"
            "<title>xiaochen PWA</title></head>"
            "<body style='font-family:sans-serif;padding:40px;text-align:center;'>"
            "<h1>小宸 PWA</h1>"
            "<p>批 6b 的粉嘟嘟界面马上上线。</p>"
            "<p style='color:#999;font-size:12px;'>built by Cyber</p>"
            "</body></html>"
        )
        return http_text(http.HTTPStatus.OK, placeholder, "text/html; charset=utf-8")

    return None  # 其他 path 走 websocket


async def broadcast(room, msg, exclude_cid=None):
    """给房间里其他 client 全部连接发消息。"""
    data = json.dumps(msg, ensure_ascii=False)
    dead_wss = []
    for cid, ws_list in list(ROOMS[room].items()):
        if cid == exclude_cid:
            continue
        for ws in ws_list:
            try:
                await ws.send(data)
            except Exception:
                dead_wss.append((cid, ws))
    for cid, ws in dead_wss:
        if ws in ROOMS[room].get(cid, []):
            ROOMS[room][cid].remove(ws)


async def send_to(room, target_cid, msg):
    """定向发给某个 client 的所有连接。"""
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
    """每个客户端一个 handler。首包必须是 hello。"""
    try:
        hello_raw = await asyncio.wait_for(ws.recv(), timeout=10)
        hello = json.loads(hello_raw)
        if hello.get("type") != "hello":
            await ws.close(code=4000, reason="first msg must be hello")
            return
        if hello.get("secret") != ROOM_SECRET:
            await ws.close(code=4001, reason="bad secret")
            return
        room = str(hello.get("room", "default"))
        client_id = str(hello.get("from", ""))
        if not client_id:
            await ws.close(code=4003, reason="empty client id")
            return
    except Exception as e:
        log.warning(f"handshake fail: {e}")
        try:
            await ws.close(code=4002, reason="bad hello")
        except Exception:
            pass
        return

    # 多连接追加(不踢旧)
    ROOMS[room][client_id].append(ws)
    conn_count = len(ROOMS[room][client_id])
    log.info(f"[{room}] + {client_id} (conn {conn_count})   online_cids={list(ROOMS[room].keys())}")

    # hello_ack
    try:
        await ws.send(json.dumps({
            "type": "hello_ack",
            "room": room,
            "you": client_id,
            "peers": [c for c in ROOMS[room].keys() if c != client_id and ROOMS[room][c]],
            "ts": time.time(),
        }, ensure_ascii=False))
    except Exception:
        pass

    # 是否第一条连接(用来通知对方 peer_online)
    first_conn = (conn_count == 1)
    if first_conn:
        await broadcast(room, {
            "type": "peer_online",
            "from": client_id,
            "ts": time.time(),
        }, exclude_cid=client_id)

    # 推送离线队列
    pending = OFFLINE_QUEUE[room][client_id]
    flushed = 0
    while pending:
        item = pending.popleft()
        try:
            await ws.send(json.dumps(item, ensure_ascii=False))
            flushed += 1
        except Exception:
            pending.appendleft(item)
            break
    if flushed:
        log.info(f"[{room}] flushed {flushed} queued msgs to {client_id}")

    try:
        async for raw in ws:
            try:
                msg = json.loads(raw)
            except Exception:
                continue
            msg["from"] = client_id
            msg["ts"] = time.time()
            t = msg.get("type", "")

            if t == "ping":
                try:
                    await ws.send(json.dumps({"type": "pong", "ts": time.time()}))
                except Exception:
                    break
                continue

            # 存历史(非瞬时类型)
            if t and t not in EPHEMERAL_TYPES:
                store_message(room, client_id, t, msg)

            to = msg.get("to", "*")
            if to == "*":
                await broadcast(room, msg, exclude_cid=client_id)
            else:
                await send_to(room, to, msg)

    except websockets.ConnectionClosed:
        pass
    except Exception as e:
        log.warning(f"[{room}] {client_id} handler error: {e}")
    finally:
        # 移除当前连接
        if ws in ROOMS[room].get(client_id, []):
            ROOMS[room][client_id].remove(ws)
        remaining = len(ROOMS[room].get(client_id, []))
        log.info(f"[{room}] - {client_id} (conn remain {remaining})")

        # 只有最后一条连接断了,才通知对方 peer_offline
        if remaining == 0:
            await broadcast(room, {
                "type": "peer_offline",
                "from": client_id,
                "ts": time.time(),
            }, exclude_cid=client_id)


async def main():
    init_db()
    log.info(f"xiaochen-relay v2 listening on 0.0.0.0:{PORT}")
    log.info(f"HTTP routes: /health /history/{{room}} /status/{{room}} /app")
    async with websockets.serve(
        handler,
        "0.0.0.0",
        PORT,
        process_request=process_request,
        ping_interval=30,
        ping_timeout=60,
        max_size=2 * 1024 * 1024,
    ):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
