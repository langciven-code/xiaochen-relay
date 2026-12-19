"""
小宸联机云中继 v3 — 批 7
  在 v2.1 基础上加位置共享对等逻辑:
  - 维护每个 client 的 sharing_location 状态
  - 只有双方都打开共享时,才转发 location_update
  - 对方关闭 → 自己端立刻收到通知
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

# room_id -> {client_id -> bool}  位置共享状态
SHARING = defaultdict(dict)
# room_id -> {client_id -> last_location_dict}  最后一次已知位置(对方上线时重发)
LAST_LOC = defaultdict(dict)

EPHEMERAL_TYPES = {"ping", "pong", "hello", "hello_ack", "peer_online", "peer_offline",
                   "location_update", "avatar_update", "read_receipt", "voice_played", "image_opened",
                   "post_opened"}  # 这些不进消息历史


def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT, room TEXT NOT NULL, sender TEXT NOT NULL,
        type TEXT NOT NULL, payload TEXT, ts REAL NOT NULL)""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_room_ts ON messages(room, ts DESC)")
    conn.execute("""CREATE TABLE IF NOT EXISTS avatars (
        room TEXT NOT NULL, client_id TEXT NOT NULL, data TEXT, ts REAL,
        PRIMARY KEY (room, client_id))""")
    conn.commit(); conn.close()
    log.info(f"DB ready at {DB_PATH}")


def store_avatar(room, client_id, data):
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.execute("INSERT OR REPLACE INTO avatars (room, client_id, data, ts) VALUES (?, ?, ?, ?)",
                     (room, client_id, data, time.time()))
        conn.commit(); conn.close()
    except Exception as e: log.warning(f"store_avatar fail: {e}")


def fetch_avatars(room):
    try:
        conn = sqlite3.connect(DB_PATH)
        rows = conn.execute("SELECT client_id, data FROM avatars WHERE room=?", (room,)).fetchall()
        conn.close()
        return {r[0]: r[1] for r in rows}
    except Exception as e: log.warning(f"fetch_avatars fail: {e}"); return {}


async def handle_avatar_update(room, sender, msg):
    """某人换了自己的头像 — 存库 + 广播给房间其他人。"""
    data = msg.get("data", "")
    if not data:
        return
    store_avatar(room, sender, data)
    log.info(f"[{room}] {sender} 换了头像 ({len(data)} chars)")
    await broadcast(room, {"type": "avatar_update", "from": sender, "data": data, "ts": time.time()},
                    exclude_cid=sender)


def store_message(room, sender, mtype, payload):
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.execute("INSERT INTO messages (room, sender, type, payload, ts) VALUES (?, ?, ?, ?, ?)",
                     (room, sender, mtype, json.dumps(payload, ensure_ascii=False), time.time()))
        conn.commit(); conn.close()
    except Exception as e: log.warning(f"store fail: {e}")


def fetch_history(room, limit=200, before_ts=None):
    try:
        conn = sqlite3.connect(DB_PATH)
        if before_ts:
            rows = conn.execute("SELECT id, sender, type, payload, ts FROM messages WHERE room=? AND ts<? ORDER BY ts DESC LIMIT ?", (room, before_ts, limit)).fetchall()
        else:
            rows = conn.execute("SELECT id, sender, type, payload, ts FROM messages WHERE room=? ORDER BY ts DESC LIMIT ?", (room, limit)).fetchall()
        conn.close()
        return [{"id":r[0],"sender":r[1],"type":r[2],"payload":json.loads(r[3]) if r[3] else {},"ts":r[4]} for r in rows]
    except Exception as e: log.warning(f"fetch fail: {e}"); return []


def fetch_trail(room, sender, since_ts, until_ts):
    """某个人在 [since_ts, until_ts) 这段时间里的轨迹点,按时间升序。"""
    try:
        conn = sqlite3.connect(DB_PATH)
        rows = conn.execute(
            "SELECT payload, ts FROM messages WHERE room=? AND sender=? AND type='trail_point' AND ts>=? AND ts<? ORDER BY ts ASC",
            (room, sender, since_ts, until_ts)).fetchall()
        conn.close()
        out = []
        for payload, ts in rows:
            try:
                p = json.loads(payload) if payload else {}
                if "lat" in p and "lng" in p:
                    out.append({"lat": p["lat"], "lng": p["lng"], "ts": ts})
            except Exception:
                pass
        return out
    except Exception as e:
        log.warning(f"fetch_trail fail: {e}")
        return []


def prune_old_trail(room, sender, keep_days=30):
    """只留最近 keep_days 天的轨迹点,别让表无限变大。"""
    try:
        cutoff = time.time() - keep_days * 86400
        conn = sqlite3.connect(DB_PATH)
        conn.execute("DELETE FROM messages WHERE room=? AND sender=? AND type='trail_point' AND ts<?", (room, sender, cutoff))
        conn.commit(); conn.close()
    except Exception as e:
        log.warning(f"prune_old_trail fail: {e}")


def http_resp(status, body, ctype="text/plain; charset=utf-8"):
    return (status, [("Content-Type", ctype)], body.encode("utf-8") if isinstance(body, str) else body)


async def process_request(path, request_headers):
    if path in ("/health", "/healthz"):
        return http_resp(http.HTTPStatus.OK, "xiaochen-relay v3 alive\n")
    if path.startswith("/history/"):
        try:
            u = urlparse(path); parts = u.path.split("/")
            room = parts[2] if len(parts) > 2 else ""
            q = parse_qs(u.query); secret = (q.get("secret") or [""])[0]
            if secret != ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            limit = min(int((q.get("limit") or ["200"])[0]), 500)
            before = float((q.get("before") or ["0"])[0]) or None
            history = fetch_history(room, limit, before)
            return http_resp(http.HTTPStatus.OK, json.dumps(history, ensure_ascii=False), "application/json; charset=utf-8")
        except Exception as e: return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")
    if path.startswith("/status/"):
        try:
            u = urlparse(path); parts = u.path.split("/")
            room = parts[2] if len(parts) > 2 else ""
            q = parse_qs(u.query); secret = (q.get("secret") or [""])[0]
            if secret != ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            online = {cid: len(wss) for cid, wss in ROOMS[room].items() if wss}
            sharing = {cid: bool(s) for cid, s in SHARING[room].items()}
            return http_resp(http.HTTPStatus.OK, json.dumps({"online":online,"sharing":sharing,"ts":time.time()}, ensure_ascii=False), "application/json; charset=utf-8")
        except Exception as e: return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")
    if path.startswith("/trail/"):
        try:
            u = urlparse(path); parts = u.path.split("/")
            room = parts[2] if len(parts) > 2 else ""
            q = parse_qs(u.query); secret = (q.get("secret") or [""])[0]
            if secret != ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            peer = (q.get("peer") or [""])[0]
            if not peer: return http_resp(http.HTTPStatus.BAD_REQUEST, "missing peer\n")
            until = float((q.get("until") or [str(time.time())])[0])
            since = float((q.get("since") or [str(until - 30*86400)])[0])
            points = fetch_trail(room, peer, since, until)
            return http_resp(http.HTTPStatus.OK, json.dumps(points, ensure_ascii=False), "application/json; charset=utf-8")
        except Exception as e: return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")
    if path.startswith("/avatars/"):
        try:
            u = urlparse(path); parts = u.path.split("/")
            room = parts[2] if len(parts) > 2 else ""
            q = parse_qs(u.query); secret = (q.get("secret") or [""])[0]
            if secret != ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            avs = fetch_avatars(room)
            return http_resp(http.HTTPStatus.OK, json.dumps(avs, ensure_ascii=False), "application/json; charset=utf-8")
        except Exception as e: return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")
    if path in ("/app", "/app/"):
        if PWA_PATH.exists():
            try:
                html = PWA_PATH.read_text(encoding="utf-8")
                return http_resp(http.HTTPStatus.OK, html, "text/html; charset=utf-8")
            except Exception as e: return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"read fail: {e}\n")
        return http_resp(http.HTTPStatus.OK, "<h1>pwa.html not found</h1>", "text/html; charset=utf-8")
    return None


async def broadcast(room, msg, exclude_cid=None):
    data = json.dumps(msg, ensure_ascii=False)
    for cid, ws_list in list(ROOMS[room].items()):
        if cid == exclude_cid: continue
        dead = []
        for ws in ws_list:
            try: await ws.send(data)
            except: dead.append(ws)
        for w in dead:
            if w in ROOMS[room].get(cid, []): ROOMS[room][cid].remove(w)


async def send_to(room, target_cid, msg):
    data = json.dumps(msg, ensure_ascii=False)
    sent = False
    ws_list = ROOMS[room].get(target_cid, [])
    dead = []
    for ws in ws_list:
        try: await ws.send(data); sent = True
        except: dead.append(ws)
    for ws in dead:
        if ws in ROOMS[room].get(target_cid, []): ROOMS[room][target_cid].remove(ws)
    if not sent: OFFLINE_QUEUE[room][target_cid].append(msg)
    return sent


async def handle_location_sharing_on(room, sender):
    """Sender 打开了位置共享。"""
    SHARING[room][sender] = True
    log.info(f"[{room}] {sender} sharing ON. room sharing: {dict(SHARING[room])}")
    # 通知对方: 我开了,状态同步
    await broadcast(room, {
        "type": "location_sharing_status",
        "from": sender,
        "sharing": True,
        "ts": time.time(),
    }, exclude_cid=sender)
    # 如果对端也在共享,立即推送各自已知的最新位置给彼此
    for peer_cid in SHARING[room]:
        if peer_cid == sender: continue
        if SHARING[room].get(peer_cid):
            # 把 peer 最后位置推给 sender
            if peer_cid in LAST_LOC[room]:
                await send_to(room, sender, LAST_LOC[room][peer_cid])
            # 把 sender 最后位置推给 peer(如果有)
            if sender in LAST_LOC[room]:
                await send_to(room, peer_cid, LAST_LOC[room][sender])


async def handle_location_sharing_off(room, sender):
    """Sender 关了。"""
    SHARING[room][sender] = False
    LAST_LOC[room].pop(sender, None)
    log.info(f"[{room}] {sender} sharing OFF.")
    await broadcast(room, {
        "type": "location_sharing_status",
        "from": sender,
        "sharing": False,
        "ts": time.time(),
    }, exclude_cid=sender)


async def handle_location_update(room, sender, msg):
    """位置上报 — 只在双方都共享时转发。"""
    # Sender 必须在共享
    if not SHARING[room].get(sender):
        # 自动开(sender 以为已经开了)
        SHARING[room][sender] = True
    # 缓存
    LAST_LOC[room][sender] = msg
    # 只转发给同样在共享的 peer
    for peer_cid in list(ROOMS[room].keys()):
        if peer_cid == sender: continue
        if SHARING[room].get(peer_cid):
            await send_to(room, peer_cid, msg)


async def handler(ws, path=None):
    try:
        hello_raw = await asyncio.wait_for(ws.recv(), timeout=10)
        hello = json.loads(hello_raw)
        if hello.get("type") != "hello": await ws.close(code=4000); return
        if hello.get("secret") != ROOM_SECRET: await ws.close(code=4001); return
        room = str(hello.get("room", "default"))
        client_id = str(hello.get("from", ""))
        if not client_id: await ws.close(code=4003); return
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
            "sharing": {cid: bool(SHARING[room].get(cid)) for cid in ROOMS[room].keys()},
            "ts": time.time(),
        }, ensure_ascii=False))
    except: pass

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

            # === 位置共享特殊处理 ===
            if t == "location_sharing_on":
                await handle_location_sharing_on(room, client_id)
                continue
            if t == "location_sharing_off":
                await handle_location_sharing_off(room, client_id)
                continue
            if t == "location_update":
                await handle_location_update(room, client_id, msg)
                continue
            if t == "avatar_update":
                await handle_avatar_update(room, client_id, msg)
                continue

            # 存历史
            if t and t not in EPHEMERAL_TYPES:
                store_message(room, client_id, t, msg)
                if t == "trail_point":
                    prune_old_trail(room, client_id)

            to = msg.get("to", "*")
            if to == "*":
                await broadcast(room, msg, exclude_cid=client_id)
            else:
                await send_to(room, to, msg)
    except websockets.ConnectionClosed: pass
    except Exception as e: log.warning(f"[{room}] {client_id} err: {e}")
    finally:
        if ws in ROOMS[room].get(client_id, []): ROOMS[room][client_id].remove(ws)
        remaining = len(ROOMS[room].get(client_id, []))
        log.info(f"[{room}] - {client_id} (remain {remaining})")
        if remaining == 0:
            # 对端最后一条连接断,关掉位置共享
            if SHARING[room].get(client_id):
                SHARING[room][client_id] = False
                LAST_LOC[room].pop(client_id, None)
                await broadcast(room, {
                    "type": "location_sharing_status",
                    "from": client_id, "sharing": False, "ts": time.time(),
                }, exclude_cid=client_id)
            await broadcast(room, {"type":"peer_offline","from":client_id,"ts":time.time()}, exclude_cid=client_id)


async def main():
    init_db()
    log.info(f"xiaochen-relay v3 on 0.0.0.0:{PORT}   pwa={PWA_PATH.exists()}")
    async with websockets.serve(handler, "0.0.0.0", PORT, process_request=process_request,
                                 ping_interval=30, ping_timeout=60, max_size=8*1024*1024):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
