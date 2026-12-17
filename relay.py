"""
小宸联机云中继 (xiaochen-relay)
两端小宸通过这个中继互传消息。部署在 Railway。
"""
import asyncio
import json
import os
import time
import logging
import http
from collections import defaultdict, deque
import websockets

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(message)s')
log = logging.getLogger("relay")

PORT = int(os.environ.get("PORT", "8765"))
ROOM_SECRET = os.environ.get("ROOM_SECRET", "xiaochen_langchen_xiaoling_7_31_2026")

# room_id -> {client_id -> websocket}
ROOMS = defaultdict(dict)
# room_id -> {client_id -> deque of pending messages}
OFFLINE_QUEUE = defaultdict(lambda: defaultdict(lambda: deque(maxlen=500)))


async def process_request(path, request_headers):
    """HTTP 健康检查端点 — 给 Railway 和 UptimeRobot 用。"""
    if path in ("/health", "/", "/healthz"):
        return (
            http.HTTPStatus.OK,
            [("Content-Type", "text/plain; charset=utf-8")],
            b"xiaochen-relay alive\n",
        )
    return None  # 否则进入 websocket 握手


async def broadcast(room, msg, exclude=None):
    data = json.dumps(msg, ensure_ascii=False)
    dead = []
    for cid, ws in list(ROOMS[room].items()):
        if cid == exclude:
            continue
        try:
            await ws.send(data)
        except Exception:
            dead.append(cid)
    for cid in dead:
        ROOMS[room].pop(cid, None)


async def send_to(room, target_id, msg):
    """定向发,不在线则进离线队列。"""
    ws = ROOMS[room].get(target_id)
    if ws:
        try:
            await ws.send(json.dumps(msg, ensure_ascii=False))
            return True
        except Exception:
            pass
    OFFLINE_QUEUE[room][target_id].append(msg)
    return False


async def handler(ws, path=None):
    """每个客户端一个 handler。首包必须是 hello {room, from, secret}。"""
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

    # 如果已有同名客户端(旧连接),踢掉旧的
    old = ROOMS[room].get(client_id)
    if old is not None and old is not ws:
        try:
            await old.close(code=4010, reason="replaced by new connection")
        except Exception:
            pass

    ROOMS[room][client_id] = ws
    online_now = list(ROOMS[room].keys())
    log.info(f"[{room}] + {client_id}   online={online_now}")

    # 握手 ack
    try:
        await ws.send(json.dumps({
            "type": "hello_ack",
            "room": room,
            "you": client_id,
            "peers": [c for c in online_now if c != client_id],
            "ts": time.time(),
        }, ensure_ascii=False))
    except Exception:
        pass

    # 通知对方上线
    await broadcast(room, {
        "type": "peer_online",
        "from": client_id,
        "ts": time.time(),
    }, exclude=client_id)

    # 刷离线队列
    pending = OFFLINE_QUEUE[room][client_id]
    flushed = 0
    while pending:
        item = pending.popleft()
        try:
            await ws.send(json.dumps(item, ensure_ascii=False))
            flushed += 1
        except Exception:
            # 送回队首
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
            t = msg.get("type")

            if t == "ping":
                try:
                    await ws.send(json.dumps({"type": "pong", "ts": time.time()}))
                except Exception:
                    break
                continue

            to = msg.get("to", "*")
            if to == "*":
                # 广播给房间其他人
                await broadcast(room, msg, exclude=client_id)
                # 对方不在线时也进 offline queue(给房间里应该有的其他 client)
                # 简化:只对 known peers 存
                for peer_id in list(ROOMS[room].keys()):
                    if peer_id == client_id:
                        continue
                    if peer_id not in ROOMS[room]:  # 不会发生,但以防
                        OFFLINE_QUEUE[room][peer_id].append(msg)
            else:
                await send_to(room, to, msg)

    except websockets.ConnectionClosed:
        pass
    except Exception as e:
        log.warning(f"[{room}] {client_id} handler error: {e}")
    finally:
        if ROOMS[room].get(client_id) is ws:
            del ROOMS[room][client_id]
        log.info(f"[{room}] - {client_id}   online={list(ROOMS[room].keys())}")
        await broadcast(room, {
            "type": "peer_offline",
            "from": client_id,
            "ts": time.time(),
        }, exclude=client_id)


async def main():
    log.info(f"xiaochen-relay listening on 0.0.0.0:{PORT}")
    log.info(f"health check:   /health")
    async with websockets.serve(
        handler,
        "0.0.0.0",
        PORT,
        process_request=process_request,
        ping_interval=30,
        ping_timeout=60,
        max_size=2 * 1024 * 1024,  # 2 MiB,够传文字和短指令
    ):
        await asyncio.Future()  # 永远跑


if __name__ == "__main__":
    asyncio.run(main())
