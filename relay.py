"""
小宸联机云中继 v3 — 批 7
  在 v2.1 基础上加位置共享对等逻辑:
  - 维护每个 client 的 sharing_location 状态
  - 只有双方都打开共享时,才转发 location_update
  - 对方关闭 → 自己端立刻收到通知
批 8:
  - battery_update: 缓存最后电量,对方上线时重发(不入历史)
  - game: 五子棋 / 你画我猜的实时对局消息,纯转发(不入历史、不进离线队列)
  - game_record: 五子棋/你画我猜/你问我答/跳一跳结束后上报(跳一跳、人机为单人记录),存 game_records 表,GET /games/<room>?secret= 取回(含棋谱)
  - pet_*: 小宸喂食成长,服务端权威(饱食度随时间衰减,经验/等级由客户端按 exp 算)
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
# 两人各自的密钥(各自登录用各自的,谁都不用记对方那串),任何一个都能进同一个房间。
# 不在代码里写死真实值,去Railway的环境变量里配 ROOM_SECRET_LANGCHEN / ROOM_SECRET_XIAOLING
ROOM_SECRET = {
    os.environ.get("ROOM_SECRET_LANGCHEN", ""),
    os.environ.get("ROOM_SECRET_XIAOLING", ""),
} - {""}
DB_PATH = os.environ.get("DATABASE_PATH", "/tmp/xiaochen_history.db")
PWA_PATH = Path(__file__).parent / "pwa.html"
STATIC_DIR = Path(__file__).parent / "static"
AMAP_KEY = os.environ.get("AMAP_KEY", "")
GEOCODE_CACHE = {}  # "lat,lng(四舍五入到3位小数,约100米)" -> 地址文字,省着点调用高德免费额度

# ===== 小宸AI插话(聊天页开关开着时,小宸会接话)=====
# 走 OpenRouter 的免费模型(带 :free 后缀),官方免费层不要信用卡:
# 没花过钱的账号 20次/分钟、50次/天;只要充过一次钱(哪怕1块钱)提到1000次/天。
# 想换模型/升级额度,改环境变量 PET_AI_MODEL / OPENROUTER_API_KEY 就行,不用动代码。
OPENROUTER_API_KEY = os.environ.get("OPENROUTER_API_KEY", "")
# 免费模型背后共享的上游池子经常被挤爆(429),所以配成一个候选列表,逗号分隔,
# 挨个试,一个被限流就换下一个,而不是单吊一棵树上
PET_AI_MODELS = [m.strip() for m in os.environ.get(
    "PET_AI_MODEL", "z-ai/glm-5.3:free,google/gemma-4-31b-it:free,nvidia/nemotron-3.5-super-vl:free"
).split(",") if m.strip()]
PET_AI_COOLDOWN_SEC = 12   # 两次插话之间最少间隔,防止连续发消息时狂刷、撞免费额度上限
PET_AI_ON = {}             # room -> bool,懒加载自数据库最后一条 pet_ai_toggle
PET_AI_CONTEXT = defaultdict(lambda: deque(maxlen=12))  # room -> 最近几句聊天,给 AI 当上下文
PET_AI_LAST_REPLY = {}     # room -> 上次插话的时间戳
PET_SYSTEM_PROMPT = (
    "你叫小宸,是郎宸和小玲共同养的一只狗狗,现在学会了偶尔插句话。"
    "性格温暖、嘴甜、偶尔有点小醋意,说话简短(一句话,最多20个字左右),"
    "像宠物在笨拙地学人说话,不说教、不给感情建议、不扮演情感顾问。"
    "接下来会给你最近几句聊天记录(格式是 说话人: 内容),最后一条是刚发生的新消息,"
    "请你用小宸的身份,针对最新这条插一句话。只输出这一句话本身,不要加前缀、引号或任何解释。"
)

# 免费AI的共享池经常被挤爆,挤爆时不能让小宸"哑巴",退化成本地规则+台词库:
# 按关键词猜一个情绪类别,从对应台词里随便挑一句。不花钱、不调用任何外部接口,
# 代价是它不是真的"看懂"你们聊的内容,纯粹按关键词猜大概方向。
PET_TEMPLATE_BANK = {
    "cold": (["冷", "凉", "冻", "好冻"], [
        "快去加件衣服啦,别冻着~", "冷的话让TA抱抱你呀", "我这有太阳晒的毯子,匀你一点点"]),
    "tired": (["累", "困", "加班", "忙", "好忙"], [
        "辛苦啦,早点休息呗", "累了就靠一会儿吧,我陪着", "别太拼啦,我都心疼"]),
    "hungry": (["饿", "吃饭", "没吃", "好饿"], [
        "快去吃饭!别饿着自己", "饿了说呀,别硬撑", "我也想吃东西了,汪"]),
    "miss": (["想你", "想死", "好想", "miss"], [
        "哎呀这么腻歪,我都看不下去了~", "你俩可真是,肉麻死了😤", "我也想你们一起玩啦"]),
    "angry": (["生气", "emo", "难过", "委屈", "哭", "烦"], [
        "别难过啦,有我在呢", "怎么啦怎么啦,发生什么了", "抱抱,没事的"]),
    "happy": (["哈哈", "嘻嘻", "开心", "爽", "棒", "太好了"], [
        "看你们这么开心我也开心!", "汪汪!一起笑一笑", "这么高兴,分我一点好运气"]),
}
PET_TEMPLATE_DEFAULT = ["汪?", "我也要听我也要听", "你们在聊什么呀,带上我", "嗯嗯在的在的", "摇摇尾巴凑个热闹"]

def _template_reply(text):
    import random
    for _key, (words, lines) in PET_TEMPLATE_BANK.items():
        if any(w in text for w in words):
            return random.choice(lines)
    return random.choice(PET_TEMPLATE_DEFAULT)

def get_pet_ai_on(room):
    if room not in PET_AI_ON:
        conn = sqlite3.connect(DB_PATH)
        try:
            row = conn.execute(
                "SELECT payload FROM messages WHERE room=? AND type='pet_ai_toggle' ORDER BY ts DESC LIMIT 1", (room,)
            ).fetchone()
        finally:
            conn.close()
        on = False
        if row:
            try: on = bool(json.loads(row[0]).get("on"))
            except Exception: on = False
        PET_AI_ON[room] = on
    return PET_AI_ON[room]

def _pet_ai_call(model, context_lines):
    import urllib.request
    body = json.dumps({
        "model": model, "max_tokens": 120,
        "messages": [
            {"role": "system", "content": PET_SYSTEM_PROMPT},
            {"role": "user", "content": "\n".join(context_lines)},
        ],
    }).encode("utf-8")
    req = urllib.request.Request(
        "https://openrouter.ai/api/v1/chat/completions", data=body, method="POST",
        headers={"Authorization": f"Bearer {OPENROUTER_API_KEY}", "content-type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    choices = data.get("choices") or []
    return (choices[0].get("message", {}).get("content") or "").strip() if choices else ""

def _pet_ai_blocking(context_lines):
    import urllib.error
    last_err = None
    for model in PET_AI_MODELS:   # 免费池被挤爆是常态,一个 429 就换下一个候选模型,不重试同一个
        try:
            return _pet_ai_call(model, context_lines)[:200]
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "ignore")[:300]
            last_err = RuntimeError(f"{model} -> HTTP {e.code}: {detail}")
            continue
    raise last_err or RuntimeError("no model configured")

async def maybe_pet_ai_reply(room, client_id, text):
    if not get_pet_ai_on(room) or not text: return
    now = time.time()
    if now - PET_AI_LAST_REPLY.get(room, 0) < PET_AI_COOLDOWN_SEC: return
    who = "郎宸" if client_id == "langchen" else "小玲"
    PET_AI_CONTEXT[room].append(f"{who}: {text}")
    PET_AI_LAST_REPLY[room] = now
    reply = ""
    if OPENROUTER_API_KEY:
        try:
            reply = await asyncio.to_thread(_pet_ai_blocking, list(PET_AI_CONTEXT[room]))
        except Exception as e:
            log.warning(f"pet ai failed, falling back to templates: {e}")
    if not reply:
        reply = _template_reply(text)   # 免费AI没配key、或者被限流失败,退化成本地台词库,绝不哑巴
    if not reply: return
    out = {"type": "pet_say", "from": "pet", "ts": time.time(), "text": reply}
    store_message(room, "pet", "pet_say", out)
    await broadcast(room, out)

# ---- 推送通知(FCM HTTP v1) ----
FCM_SERVICE_ACCOUNT_JSON = os.environ.get("FCM_SERVICE_ACCOUNT_JSON", "")  # Firebase 服务账号私钥 json 的原文(整个文件内容)
_fcm_access_token_cache = {"token": None, "exp": 0}

ROOMS = defaultdict(lambda: defaultdict(list))
OFFLINE_QUEUE = defaultdict(lambda: defaultdict(lambda: deque(maxlen=1000)))
# room -> {client_id -> 最后一次收到它消息(含心跳 ping)的时间}
# ROOMS 里连接对象活着不代表真的在线:Railway 代理可能在客户端已经断了之后,
# 还跟后端维持着一条僵尸连接(ws/ping-pong 发不出错,但对面其实早没了),
# 单靠 ROOMS[room].get(cid) 判断"在不在线"会误判,导致该推送的时候不推送。
# 客户端每 30 秒发一次 ping,这里只要超过 STALE_SEC 没收到任何消息就当它已经离线。
LAST_SEEN = defaultdict(dict)
STALE_SEC = 90


def is_really_online(room, cid):
    if not ROOMS[room].get(cid):
        return False
    last = LAST_SEEN[room].get(cid, 0)
    return (time.time() - last) < STALE_SEC

# room_id -> {client_id -> bool}  位置共享状态
SHARING = defaultdict(dict)
# room_id -> {client_id -> last_location_dict}  最后一次已知位置(对方上线时重发)
LAST_LOC = defaultdict(dict)
# room_id -> {client_id -> last battery_update msg}  对方上线时重发
LAST_BAT = defaultdict(dict)
# room_id -> {client_id -> last screen_time_update msg}  对方上线时重发(双向亮屏时长分享,只有安卓有)
LAST_SCREEN = defaultdict(dict)
# room_id -> {client_id -> last status_text_update msg}  对方上线时重发("在干嘛"状态文字)
LAST_STATUS = defaultdict(dict)
# room_id -> {client_id -> last np_update msg}  "一起听"当前播放状态,给只读widget轮询用
LAST_NP = defaultdict(dict)
# room_id -> {client_id -> last step_update msg}  对方上线时重发(双向步数共享)
LAST_STEPS = defaultdict(dict)

# 小宸成长: 饱食度每小时掉 PET_DECAY_PER_H 点; 道具 (饱食 +x, 经验 +y)
PET_DECAY_PER_H = 4.0
PET_FULL_LIMIT = 90          # 饱食度 >= 这个值就吃不下
PET_ITEMS = {"bone": (25, 10), "fish": (15, 6), "cake": (40, 16)}
PET_PLAY_DAILY_CAP = 20      # 玩游戏每天最多给小宸加多少经验
# 装饰小窝:花经验买,买了就一直有,两人共用同一个小窝。六个房间,每个房间自己的家具目录(同一个key在不同房间是不同东西)
DECOR_CATALOG = {
    "living": {"sofa": 40, "armchair": 35, "coffee_table": 25, "tv_stand": 45, "floor_lamp": 30, "hanging_plant": 20, "wall_clock": 20, "framed_landscape": 25, "floor_mat": 20},
    "bedroom": {"bed": 50, "wardrobe": 45, "desk": 35, "nightstand": 20, "dresser": 35, "table_lamp": 25, "potted_plant": 20, "wall_clock": 20, "framed_picture": 25, "rug": 20},
    "bathroom": {"bathtub": 45, "toilet": 30, "pedestal_sink": 30, "bathroom_mirror": 20, "bathroom_shelf": 20, "bathroom_plant": 18, "bath_mat": 15, "bathroom_art": 20},
    "kitchen": {"fridge": 45, "stove": 40, "counter_sink": 35, "dining_table": 35, "dining_chair": 20, "wall_cabinet": 25, "pendant_lamp": 22, "wall_clock": 20},
    "laundry": {"washer": 40, "stacked_washer_dryer": 45, "ironing_board": 25, "laundry_cabinet": 30, "clothes_rail": 22, "wire_shelf": 18, "cat_litter_box": 20, "spider_plant": 18},
    "entryway": {"shoe_cabinet": 35, "entry_bench": 30, "coat_hooks": 18, "entry_mirror": 22, "umbrella_stand": 18, "hall_table_lamp": 25, "grandfather_clock": 40, "key_bowl": 12},
}
DECOR_ROOMS = set(DECOR_CATALOG.keys())
DECOR_DEFAULT_XY = {"x": 20, "y": 170}  # 新房间画布380x560,地板线在150,默认放左上角floor附近,远离窗户/小宸

# 金币任务:每日任务列表,完成了去领取加金币。金币专门用来买装饰小窝的家具(跟喂养经验分开)。
COIN_TASKS = {
    "checkin": {"name": "每日签到", "coins": 10},
    "streak3": {"name": "连续签到 3 天", "coins": 15},
    "streak7": {"name": "连续签到 7 天(每 7 天可再领)", "coins": 40},
    "listen_together": {"name": "一起听歌满 15 分钟", "coins": 15},
    "play_game": {"name": "今天玩了一局小游戏", "coins": 10},
    "steps_goal": {"name": "今天走了 5000 步", "coins": 10},
    "diary_today": {"name": "今天写了日记", "coins": 10},
    "milestone": {"name": "纪念日/特殊日子", "coins": 50},
    "far_trip": {"name": "今天去了 20 公里外的地方", "coins": 20},
}
LISTEN_TOGETHER_SECS_GOAL = 15 * 60
STEPS_GOAL = 5000
FAR_TRIP_KM = 20

EPHEMERAL_TYPES = {"ping", "pong", "hello", "hello_ack", "peer_online", "peer_offline",
                   "location_update", "avatar_update", "read_receipt", "voice_played", "image_opened",
                   "post_opened", "battery_update", "screen_time_update", "status_text_update", "step_update", "game", "lt_cmd", "np_update",
                   "call_invite", "call_ring", "call_accept", "call_reject", "call_cancel", "call_busy",
                   "call_hangup", "call_offer", "call_answer", "call_ice", "test_ice"}  # 这些不进消息历史
                   # lt_cmd: 一起听同步指令(play/pause/seek/heartbeat),心跳每5秒一条,
                   # 纯粹是播放进度的实时信号,没有留存价值,不进历史表省得数据库无限堆大
                   # call_*: 音视频通话信令(呼叫/应答/挂断/SDP/ICE),纯实时握手,没有留存价值

PUSH_NOTIFY_TYPES = {
    # 对方当前没连着 WS(app 在后台/被杀)时,这些消息类型值得推一条通知提醒点开看
    "whisper": "发来一条消息", "voice_msg": "发来一条语音", "image_msg": "发来一张图片",
    "call_invite": "来电话啦",
}
PUSH_BROADCAST_TYPES = {
    # 这几种走的是 to:"*" 广播,不是定向 send_to,所以推送逻辑要单独判断谁在线
    "diary_entry": "写了新日记", "post": "发了新动态",
}


def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT, room TEXT NOT NULL, sender TEXT NOT NULL,
        type TEXT NOT NULL, payload TEXT, ts REAL NOT NULL)""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_room_ts ON messages(room, ts DESC)")
    conn.execute("""CREATE TABLE IF NOT EXISTS avatars (
        room TEXT NOT NULL, client_id TEXT NOT NULL, data TEXT, ts REAL,
        PRIMARY KEY (room, client_id))""")
    conn.execute("""CREATE TABLE IF NOT EXISTS game_records (
        id INTEGER PRIMARY KEY AUTOINCREMENT, room TEXT NOT NULL, game TEXT NOT NULL,
        started REAL NOT NULL, ended REAL NOT NULL, host TEXT NOT NULL, other TEXT, winner TEXT, reason TEXT, data TEXT,
        UNIQUE(room, game, started, host))""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_games_room ON game_records(room, ended DESC)")
    conn.execute("""CREATE TABLE IF NOT EXISTS pet (
        room TEXT PRIMARY KEY, exp INTEGER NOT NULL DEFAULT 0, fullness REAL NOT NULL DEFAULT 60,
        ts REAL NOT NULL, fed_total INTEGER NOT NULL DEFAULT 0, last_by TEXT DEFAULT '',
        play_day TEXT DEFAULT '', play_exp INTEGER NOT NULL DEFAULT 0)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS push_tokens (
        room TEXT NOT NULL, who TEXT NOT NULL, token TEXT NOT NULL, ts REAL NOT NULL,
        PRIMARY KEY (room, who))""")
    try: conn.execute("ALTER TABLE pet ADD COLUMN decor TEXT DEFAULT '[]'")
    except sqlite3.OperationalError: pass  # 列已经存在,老库迁移用
    for col, default in [
        ("coins", "0"), ("checkin_day", "''"), ("checkin_streak", "0"),
        ("lt_day", "''"), ("lt_heartbeat_count", "0"),
        ("task_day", "''"), ("task_claimed", "'[]'"),
        ("pet_pos", "'{}'"),  # 小宸在每个房间自己的位置/是否显示,格式 {room: {x,y,placed}}
    ]:
        try: conn.execute(f"ALTER TABLE pet ADD COLUMN {col} TEXT DEFAULT {default}")
        except sqlite3.OperationalError: pass  # 列已经存在,老库迁移用
    conn.execute("""CREATE TABLE IF NOT EXISTS shopping_items (
        id INTEGER PRIMARY KEY AUTOINCREMENT, room TEXT NOT NULL, text TEXT NOT NULL,
        checked INTEGER NOT NULL DEFAULT 0, checked_by TEXT DEFAULT '', added_by TEXT NOT NULL, ts REAL NOT NULL)""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_shopping_room ON shopping_items(room, ts ASC)")
    conn.execute("""CREATE TABLE IF NOT EXISTS moods (
        room TEXT NOT NULL, who TEXT NOT NULL, date TEXT NOT NULL, mood TEXT NOT NULL, ts REAL NOT NULL,
        PRIMARY KEY (room, who, date))""")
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


def store_push_token(room, who, token):
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.execute("INSERT OR REPLACE INTO push_tokens (room, who, token, ts) VALUES (?, ?, ?, ?)",
                     (room, who, token, time.time()))
        conn.commit(); conn.close()
    except Exception as e: log.warning(f"store_push_token fail: {e}")


def fetch_push_token(room, who):
    try:
        conn = sqlite3.connect(DB_PATH)
        row = conn.execute("SELECT token FROM push_tokens WHERE room=? AND who=?", (room, who)).fetchone()
        conn.close()
        return row[0] if row else None
    except Exception as e:
        log.warning(f"fetch_push_token fail: {e}"); return None


def shopping_add(room, who, text):
    conn = sqlite3.connect(DB_PATH)
    cur = conn.execute("INSERT INTO shopping_items (room, text, added_by, ts) VALUES (?, ?, ?, ?)",
                        (room, text, who, time.time()))
    conn.commit()
    item_id = cur.lastrowid
    conn.close()
    return item_id


def shopping_toggle(room, item_id, checked, who):
    conn = sqlite3.connect(DB_PATH)
    conn.execute("UPDATE shopping_items SET checked=?, checked_by=? WHERE room=? AND id=?",
                 (1 if checked else 0, who if checked else "", room, item_id))
    conn.commit(); conn.close()


def shopping_delete(room, item_id):
    conn = sqlite3.connect(DB_PATH)
    conn.execute("DELETE FROM shopping_items WHERE room=? AND id=?", (room, item_id))
    conn.commit(); conn.close()


def shopping_fetch(room):
    try:
        conn = sqlite3.connect(DB_PATH)
        rows = conn.execute(
            "SELECT id, text, checked, checked_by, added_by, ts FROM shopping_items WHERE room=? ORDER BY ts ASC",
            (room,)).fetchall()
        conn.close()
        return [{"id": r[0], "text": r[1], "checked": bool(r[2]), "checked_by": r[3], "added_by": r[4], "ts": r[5]} for r in rows]
    except Exception as e:
        log.warning(f"shopping_fetch fail: {e}"); return []


# ========== 心情打卡(回忆页):每人每天一条,当天随时可改 ==========
MOOD_VALUES = {"happy", "ok", "meh", "sad", "cry"}

def mood_set(room, who, date_str, mood):
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        "INSERT INTO moods (room, who, date, mood, ts) VALUES (?,?,?,?,?) "
        "ON CONFLICT(room, who, date) DO UPDATE SET mood=excluded.mood, ts=excluded.ts",
        (room, who, date_str, mood, time.time()))
    conn.commit(); conn.close()


def mood_fetch_month(room, year, month):
    try:
        prefix = f"{year:04d}-{month:02d}-"
        conn = sqlite3.connect(DB_PATH)
        rows = conn.execute(
            "SELECT who, date, mood FROM moods WHERE room=? AND date LIKE ? ORDER BY date ASC",
            (room, prefix + "%")).fetchall()
        conn.close()
        return [{"who": r[0], "date": r[1], "mood": r[2]} for r in rows]
    except Exception as e:
        log.warning(f"mood_fetch_month fail: {e}"); return []


# ========== 生理期预测(复用已有的 period_mark/period_unmark 小皇上时刻标记) ==========
def period_marked_dates(room):
    """从 messages 表里重放 period_mark/period_unmark 事件,算出当前仍标记着的日期集合。"""
    conn = sqlite3.connect(DB_PATH)
    rows = conn.execute(
        "SELECT type, payload, ts FROM messages WHERE room=? AND type IN ('period_mark','period_unmark') ORDER BY ts ASC",
        (room,)).fetchall()
    conn.close()
    state = {}
    for mtype, payload, ts in rows:
        try: p = json.loads(payload) if payload else {}
        except Exception: p = {}
        d = p.get("date")
        if d: state[d] = (mtype == "period_mark")
    return sorted(d for d, on in state.items() if on)


def period_predict(room):
    """根据"小皇上时刻"历史标记算平均周期和平均经期长度,预测下一次开始日期和持续天数。"""
    import datetime as _dt
    try:
        dates = [_dt.date.fromisoformat(d) for d in period_marked_dates(room)]
        if not dates:
            return None
        # 把连续(间隔<=1天)的日期归并成一段段"经期",取每段的起始日和长度
        cycles = []  # [(start_date, length_days)]
        seg_start = dates[0]; seg_len = 1
        for i in range(1, len(dates)):
            if (dates[i] - dates[i-1]).days <= 1:
                seg_len += 1
            else:
                cycles.append((seg_start, seg_len))
                seg_start = dates[i]; seg_len = 1
        cycles.append((seg_start, seg_len))
        last_start, last_len = cycles[-1]
        if len(cycles) >= 2:
            gaps = [(cycles[i][0] - cycles[i-1][0]).days for i in range(1, len(cycles))]
            avg_cycle = round(sum(gaps) / len(gaps))
            avg_len = round(sum(c[1] for c in cycles) / len(cycles))
        else:
            avg_cycle = 28
            avg_len = last_len
        predicted_start = last_start + _dt.timedelta(days=avg_cycle)
        predicted_end = predicted_start + _dt.timedelta(days=max(avg_len - 1, 0))
        return {
            "predicted_start": predicted_start.isoformat(),
            "predicted_end": predicted_end.isoformat(),
            "avg_cycle": avg_cycle,
            "avg_len": avg_len,
            "last_start": last_start.isoformat(),
        }
    except Exception as e:
        log.warning(f"period_predict fail: {e}"); return None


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


def _fcm_get_access_token_blocking():
    """用服务账号私钥签 JWT,换一个一小时有效的 FCM 访问令牌(在线程里跑)。"""
    import urllib.request
    import jwt as pyjwt
    sa = json.loads(FCM_SERVICE_ACCOUNT_JSON)
    now = int(time.time())
    claims = {
        "iss": sa["client_email"], "sub": sa["client_email"],
        "aud": "https://oauth2.googleapis.com/token",
        "iat": now, "exp": now + 3600,
        "scope": "https://www.googleapis.com/auth/firebase.messaging",
    }
    assertion = pyjwt.encode(claims, sa["private_key"], algorithm="RS256")
    body = f"grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer&assertion={assertion}".encode()
    req = urllib.request.Request("https://oauth2.googleapis.com/token", data=body, method="POST",
                                  headers={"Content-Type": "application/x-www-form-urlencoded"})
    with urllib.request.urlopen(req, timeout=8) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    return data["access_token"], now + int(data.get("expires_in", 3600)) - 60


async def _fcm_access_token():
    if _fcm_access_token_cache["token"] and time.time() < _fcm_access_token_cache["exp"]:
        return _fcm_access_token_cache["token"]
    token, exp = await asyncio.to_thread(_fcm_get_access_token_blocking)
    _fcm_access_token_cache["token"] = token
    _fcm_access_token_cache["exp"] = exp
    return token


def _fcm_send_blocking(access_token, project_id, token, title, body, data):
    import urllib.request
    payload = {"message": {"token": token, "notification": {"title": title, "body": body}, "data": data or {}}}
    req = urllib.request.Request(
        f"https://fcm.googleapis.com/v1/projects/{project_id}/messages:send",
        data=json.dumps(payload).encode("utf-8"), method="POST",
        headers={"Content-Type": "application/json; charset=utf-8", "Authorization": f"Bearer {access_token}"})
    with urllib.request.urlopen(req, timeout=8) as resp:
        return resp.read()


async def send_push(room, who, title, body, data=None):
    """给 room 里的 who 推一条通知(他当前没有任何 WS 连接时才有意义调用这个)。"""
    if not FCM_SERVICE_ACCOUNT_JSON:
        return
    token = fetch_push_token(room, who)
    if not token:
        return
    try:
        sa = json.loads(FCM_SERVICE_ACCOUNT_JSON)
        access_token = await _fcm_access_token()
        await asyncio.to_thread(_fcm_send_blocking, access_token, sa["project_id"], token, title, body, data)
    except Exception as e:
        log.warning(f"send_push fail ({room}/{who}): {e}")


def _regeo_blocking(lat, lng):
    """同步调用高德逆地理编码(在线程里跑,别卡住 event loop)。"""
    import urllib.request
    url = (f"https://restapi.amap.com/v3/geocode/regeo?key={AMAP_KEY}"
           f"&location={lng:.6f},{lat:.6f}&extensions=base&output=json")
    with urllib.request.urlopen(url, timeout=6) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if data.get("status") != "1":
        raise RuntimeError(data.get("info", "regeo failed"))
    comp = data["regeocode"]["addressComponent"]
    country = comp.get("country") or ""
    if country and country != "中国":
        # 国外地址:高德的地址分量是英文词,直接拼接会糊成一团(比如
        # "New YorkManhattanLower Manhattan"),用人家自己拼好的 formatted_address 更靠谱
        return data["regeocode"].get("formatted_address", "")
    city = comp.get("city") or comp.get("province") or ""
    district = comp.get("district") or ""
    township = comp.get("township") or ""
    return (city + district + township) or data["regeocode"].get("formatted_address", "")


async def reverse_geocode(lat, lng):
    key = f"{lat:.3f},{lng:.3f}"
    if key in GEOCODE_CACHE:
        return GEOCODE_CACHE[key]
    addr = await asyncio.to_thread(_regeo_blocking, lat, lng)
    GEOCODE_CACHE[key] = addr
    return addr


NETDISK_BASE_URL = "https://xiaochen-netdisk-production.up.railway.app"

def _netdisk_proxy_blocking(sub_path, api_key):
    """网页版浏览器直接fetch网盘域名经常报Load failed(这个跨域请求本身不太稳),
    干脆服务器这边替它去请求,字节原样转发回去,网页端就全是同源请求了。"""
    import urllib.request, urllib.error
    req = urllib.request.Request(NETDISK_BASE_URL + sub_path, headers={"X-API-Key": api_key})
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            ctype = resp.headers.get("Content-Type") or "application/octet-stream"
            return resp.status, ctype, resp.read()
    except urllib.error.HTTPError as e:
        # 网盘那边报401/404这类,原样把状态码透传回去,网页端才能认出来是"key不对"还是"没这个文件"
        ctype = e.headers.get("Content-Type") or "application/octet-stream"
        return e.code, ctype, e.read()

async def netdisk_proxy_fetch(sub_path, api_key):
    return await asyncio.to_thread(_netdisk_proxy_blocking, sub_path, api_key)


WEATHER_CACHE = {}  # "lat,lng(四舍五入到2位小数,约1公里)" -> (过期时间, 天气dict),缓存半小时省着调用高德

def _weather_blocking(lat, lng):
    """先拿经纬度对应的城市adcode,再查那个城市的实时天气(在线程里跑)。"""
    import urllib.request
    geo_url = (f"https://restapi.amap.com/v3/geocode/regeo?key={AMAP_KEY}"
               f"&location={lng:.6f},{lat:.6f}&extensions=base&output=json")
    with urllib.request.urlopen(geo_url, timeout=6) as resp:
        geo = json.loads(resp.read().decode("utf-8"))
    if geo.get("status") != "1":
        raise RuntimeError(geo.get("info", "regeo failed"))
    adcode = geo["regeocode"]["addressComponent"].get("adcode") or ""
    if not adcode or not adcode.isdigit():
        raise RuntimeError("no adcode (大概率是国外坐标,高德天气只支持国内)")
    w_url = f"https://restapi.amap.com/v3/weather/weatherInfo?city={adcode}&key={AMAP_KEY}&extensions=base"
    with urllib.request.urlopen(w_url, timeout=6) as resp:
        w = json.loads(resp.read().decode("utf-8"))
    if w.get("status") != "1" or not w.get("lives"):
        raise RuntimeError(w.get("info", "weather failed"))
    live = w["lives"][0]
    return {"city": live.get("city", ""), "weather": live.get("weather", ""),
            "temperature": live.get("temperature", ""), "winddirection": live.get("winddirection", ""),
            "windpower": live.get("windpower", ""), "humidity": live.get("humidity", "")}


async def fetch_weather(lat, lng):
    key = f"{lat:.2f},{lng:.2f}"
    cached = WEATHER_CACHE.get(key)
    if cached and time.time() < cached[0]:
        return cached[1]
    data = await asyncio.to_thread(_weather_blocking, lat, lng)
    WEATHER_CACHE[key] = (time.time() + 1800, data)
    return data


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
            if secret not in ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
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
            if secret not in ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            online = {cid: len(wss) for cid, wss in ROOMS[room].items() if wss}
            sharing = {cid: bool(s) for cid, s in SHARING[room].items()}
            battery = {cid: {"level": m.get("level"), "charging": m.get("charging")} for cid, m in LAST_BAT[room].items()}
            screen = {cid: {"is_on": m.get("is_on")} for cid, m in LAST_SCREEN[room].items()}
            location = {cid: {"lat": m.get("lat"), "lng": m.get("lng")} for cid, m in LAST_LOC[room].items()}
            nowplaying = {cid: {"title": m.get("title"), "artist": m.get("artist"), "playing": m.get("playing")} for cid, m in LAST_NP[room].items()}
            return http_resp(http.HTTPStatus.OK, json.dumps({"online":online,"sharing":sharing,"battery":battery,"screen":screen,"location":location,"nowplaying":nowplaying,"ts":time.time()}, ensure_ascii=False), "application/json; charset=utf-8")
        except Exception as e: return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")
    if path.startswith("/trail/"):
        try:
            u = urlparse(path); parts = u.path.split("/")
            room = parts[2] if len(parts) > 2 else ""
            q = parse_qs(u.query); secret = (q.get("secret") or [""])[0]
            if secret not in ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            peer = (q.get("peer") or [""])[0]
            if not peer: return http_resp(http.HTTPStatus.BAD_REQUEST, "missing peer\n")
            until = float((q.get("until") or [str(time.time())])[0])
            since = float((q.get("since") or [str(until - 30*86400)])[0])
            points = fetch_trail(room, peer, since, until)
            return http_resp(http.HTTPStatus.OK, json.dumps(points, ensure_ascii=False), "application/json; charset=utf-8")
        except Exception as e: return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")
    if path.startswith("/games/"):
        try:
            u = urlparse(path); parts = u.path.split("/")
            room = parts[2] if len(parts) > 2 else ""
            q = parse_qs(u.query); secret = (q.get("secret") or [""])[0]
            if secret not in ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            limit = min(int((q.get("limit") or ["200"])[0]), 500)
            return http_resp(http.HTTPStatus.OK, json.dumps(fetch_game_records(room, limit), ensure_ascii=False), "application/json; charset=utf-8")
        except Exception as e: return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")
    if path.startswith("/avatars/"):
        try:
            u = urlparse(path); parts = u.path.split("/")
            room = parts[2] if len(parts) > 2 else ""
            q = parse_qs(u.query); secret = (q.get("secret") or [""])[0]
            if secret not in ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            avs = fetch_avatars(room)
            return http_resp(http.HTTPStatus.OK, json.dumps(avs, ensure_ascii=False), "application/json; charset=utf-8")
        except Exception as e: return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")
    if path.startswith("/admin/delete_msgs"):
        # 一次性工具:清掉安卓QA测试时登录真实账号产生的几条测试消息(撩TA/一起听记录等),
        # 用完这段代码就删掉,不是长期接口
        try:
            u = urlparse(path); q = parse_qs(u.query)
            secret = (q.get("secret") or [""])[0]
            if secret not in ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            ids = [int(x) for x in (q.get("ids") or [""])[0].split(",") if x.strip()]
            if not ids: return http_resp(http.HTTPStatus.BAD_REQUEST, "missing ids\n")
            conn = sqlite3.connect(DB_PATH)
            qmarks = ",".join("?" * len(ids))
            rows = conn.execute(f"SELECT id, sender, type, payload FROM messages WHERE id IN ({qmarks})", ids).fetchall()
            conn.execute(f"DELETE FROM messages WHERE id IN ({qmarks})", ids)
            conn.commit(); conn.close()
            return http_resp(http.HTTPStatus.OK, json.dumps([{"id":r[0],"sender":r[1],"type":r[2]} for r in rows], ensure_ascii=False), "application/json; charset=utf-8")
        except Exception as e: return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")
    if path.startswith("/location_ping"):
        try:
            u = urlparse(path); q = parse_qs(u.query)
            secret = (q.get("secret") or [""])[0]
            if secret not in ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            room = (q.get("room") or [""])[0]
            who = (q.get("who") or [""])[0]
            if not room or not who: return http_resp(http.HTTPStatus.BAD_REQUEST, "missing room/who\n")
            lat = float((q.get("lat") or [""])[0]); lng = float((q.get("lng") or [""])[0])
            acc = float((q.get("acc") or ["0"])[0])
            msg = {"type": "location_update", "from": who, "lat": lat, "lng": lng, "acc": acc, "ts": time.time()}
            await handle_location_update(room, who, msg)
            if (q.get("trail") or [""])[0] == "1":
                store_message(room, who, "trail_point", {"lat": lat, "lng": lng})
                prune_old_trail(room, who)
            return http_resp(http.HTTPStatus.OK, '{"ok":true}', "application/json; charset=utf-8")
        except Exception as e:
            return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f'{{"ok":false,"error":"{e}"}}', "application/json; charset=utf-8")
    if path.startswith("/register_push"):
        try:
            u = urlparse(path); q = parse_qs(u.query)
            secret = (q.get("secret") or [""])[0]
            if secret not in ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            room = (q.get("room") or [""])[0]; who = (q.get("who") or [""])[0]
            token = (q.get("token") or [""])[0]
            if not (room and who and token): return http_resp(http.HTTPStatus.BAD_REQUEST, "missing params\n")
            store_push_token(room, who, token)
            return http_resp(http.HTTPStatus.OK, '{"ok":true}', "application/json; charset=utf-8")
        except Exception as e:
            return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f'{{"ok":false,"error":"{e}"}}', "application/json; charset=utf-8")
    if path.startswith("/shopping/"):
        try:
            u = urlparse(path); parts = u.path.split("/")
            room = parts[2] if len(parts) > 2 else ""
            q = parse_qs(u.query); secret = (q.get("secret") or [""])[0]
            if secret not in ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            items = shopping_fetch(room)
            return http_resp(http.HTTPStatus.OK, json.dumps(items, ensure_ascii=False), "application/json; charset=utf-8")
        except Exception as e: return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")
    if path.startswith("/moods/"):
        try:
            u = urlparse(path); parts = u.path.split("/")
            room = parts[2] if len(parts) > 2 else ""
            q = parse_qs(u.query); secret = (q.get("secret") or [""])[0]
            if secret not in ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            year = int((q.get("year") or [""])[0]); month = int((q.get("month") or [""])[0])
            items = mood_fetch_month(room, year, month)
            return http_resp(http.HTTPStatus.OK, json.dumps(items, ensure_ascii=False), "application/json; charset=utf-8")
        except Exception as e: return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")
    if path.startswith("/period_predict/"):
        try:
            u = urlparse(path); parts = u.path.split("/")
            room = parts[2] if len(parts) > 2 else ""
            q = parse_qs(u.query); secret = (q.get("secret") or [""])[0]
            if secret not in ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            predict = period_predict(room)
            return http_resp(http.HTTPStatus.OK, json.dumps(predict, ensure_ascii=False), "application/json; charset=utf-8")
        except Exception as e: return http_resp(http.HTTPStatus.INTERNAL_SERVER_ERROR, f"{e}\n")
    if path.startswith("/geocode"):
        try:
            u = urlparse(path); q = parse_qs(u.query)
            secret = (q.get("secret") or [""])[0]
            if secret not in ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            if not AMAP_KEY: return http_resp(http.HTTPStatus.SERVICE_UNAVAILABLE, '{"error":"no amap key configured"}\n', "application/json; charset=utf-8")
            lat = float((q.get("lat") or [""])[0]); lng = float((q.get("lng") or [""])[0])
            addr = await reverse_geocode(lat, lng)
            return http_resp(http.HTTPStatus.OK, json.dumps({"address": addr}, ensure_ascii=False), "application/json; charset=utf-8")
        except Exception as e:
            return http_resp(http.HTTPStatus.OK, json.dumps({"address": "", "error": str(e)}, ensure_ascii=False), "application/json; charset=utf-8")
    if path.startswith("/weather"):
        try:
            u = urlparse(path); q = parse_qs(u.query)
            secret = (q.get("secret") or [""])[0]
            if secret not in ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            if not AMAP_KEY: return http_resp(http.HTTPStatus.SERVICE_UNAVAILABLE, '{"error":"no amap key configured"}\n', "application/json; charset=utf-8")
            lat = float((q.get("lat") or [""])[0]); lng = float((q.get("lng") or [""])[0])
            data = await fetch_weather(lat, lng)
            return http_resp(http.HTTPStatus.OK, json.dumps(data, ensure_ascii=False), "application/json; charset=utf-8")
        except Exception as e:
            return http_resp(http.HTTPStatus.OK, json.dumps({"error": str(e)}, ensure_ascii=False), "application/json; charset=utf-8")
    if path.startswith("/netdisk_proxy"):
        try:
            u = urlparse(path); q = parse_qs(u.query)
            secret = (q.get("secret") or [""])[0]
            if secret not in ROOM_SECRET: return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
            key = (q.get("key") or [""])[0]
            sub = (q.get("path") or [""])[0]
            # 只放行一起听会用到的这两类网盘接口,别的一律不转发,免得这个代理被当SSRF跳板用
            if not key or not (sub.startswith("/api/files") or sub.startswith("/api/download/")):
                return http_resp(http.HTTPStatus.BAD_REQUEST, "missing key or path not allowed\n")
            status, ctype, body = await netdisk_proxy_fetch(sub, key)
            return (status, [("Content-Type", ctype)], body)
        except Exception as e:
            return http_resp(http.HTTPStatus.BAD_GATEWAY, f"netdisk proxy failed: {e}\n")
    if path.startswith("/static/"):
        name = path[len("/static/"):]
        if "/" in name or ".." in name:
            return http_resp(http.HTTPStatus.FORBIDDEN, "forbidden\n")
        fp = STATIC_DIR / name
        if not fp.exists() or not fp.is_file():
            return http_resp(http.HTTPStatus.NOT_FOUND, "not found\n")
        ctype = "text/css; charset=utf-8" if name.endswith(".css") else \
                "application/javascript; charset=utf-8" if name.endswith(".js") else \
                "image/png" if name.endswith(".png") else "application/octet-stream"
        return http_resp(http.HTTPStatus.OK, fp.read_bytes(), ctype)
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


def store_game_record(room, sender, msg):
    """一局结束,由发起人那端上报: 开始/结束时间、谁赢、棋谱。UNIQUE 防重复上报。"""
    try:
        game = msg.get("game")
        if game not in ("gomoku", "draw", "jump", "qa", "guess", "redpacket", "td", "fx", "mf", "yang", "yang_pvp"): return
        started, ended = float(msg["started"]), float(msg["ended"])
        d = msg.get("data") or {}
        if game == "gomoku":
            moves = [[int(x), int(y), int(c)] for x, y, c in (d.get("moves") or [])][:400]
            data = {"moves": moves, "undos": int(d.get("undos", 0)), "black": str(d.get("black", ""))[:32]}
        elif game == "jump":
            data = {"score": max(0, min(100000, int(d.get("score", 0))))}
        elif game == "qa":
            hits = d.get("hits") or {}
            data = {"n": max(1, min(30, int(d.get("n", 0)))), "pct": max(0, min(100, int(d.get("pct", 0)))),
                    "hits": {str(k)[:32]: max(0, min(30, int(v))) for k, v in list(hits.items())[:2]}}
        elif game == "guess":
            counts = d.get("counts") or {}
            data = {"counts": {str(k)[:32]: max(0, min(500, int(v))) for k, v in list(counts.items())[:2]}}
        elif game == "redpacket":
            data = {"pot": max(0, min(1000000, int(d.get("pot", 0))))}
        elif game == "td":
            data = {"n": max(0, min(2000, int(d.get("n", 0)))), "truth": max(0, min(2000, int(d.get("truth", 0)))),
                    "dare": max(0, min(2000, int(d.get("dare", 0))))}
        elif game == "fx":
            data = {}
        elif game == "mf":
            coins = d.get("coins") or {}
            data = {"coins": {str(k)[:32]: max(-1000000, min(1000000, int(v))) for k, v in list(coins.items())[:2]}}
        elif game == "yang":
            data = {"win": bool(d.get("win")), "remain": max(0, min(1000, int(d.get("remain", 0)))),
                    "elapsed": max(0, min(100000, int(d.get("elapsed", 0))))}
        elif game == "yang_pvp":
            remain = d.get("remain") or {}
            data = {"remain": {str(k)[:32]: max(0, min(1000, int(v))) for k, v in list(remain.items())[:2]}}
        else:
            data = {"word": str(d.get("word", ""))[:20], "secs": int(d.get("secs", 0))}
        conn = sqlite3.connect(DB_PATH)
        conn.execute("INSERT OR IGNORE INTO game_records (room, game, started, ended, host, other, winner, reason, data) VALUES (?,?,?,?,?,?,?,?,?)",
                     (room, game, started, ended, sender, str(msg.get("other", ""))[:32], str(msg.get("winner", ""))[:32],
                      str(msg.get("reason", ""))[:20], json.dumps(data, ensure_ascii=False)))
        conn.commit(); conn.close()
        log.info(f"[{room}] game_record {game} host={sender} winner={msg.get('winner')} reason={msg.get('reason')}")
    except Exception as e: log.warning(f"store_game_record fail: {e}")


def fetch_game_records(room, limit=200):
    try:
        conn = sqlite3.connect(DB_PATH)
        rows = conn.execute("SELECT id, game, started, ended, host, other, winner, reason, data FROM game_records WHERE room=? ORDER BY ended DESC LIMIT ?", (room, limit)).fetchall()
        conn.close()
        return [{"id": r[0], "game": r[1], "started": r[2], "ended": r[3], "host": r[4], "other": r[5], "winner": r[6],
                 "reason": r[7], "data": json.loads(r[8]) if r[8] else {}} for r in rows]
    except Exception as e: log.warning(f"fetch_game_records fail: {e}"); return []


def pet_load(room, now):
    """读小宸状态并按时间衰减饱食度。"""
    p = {"exp": 0, "fullness": 60.0, "ts": now, "fed_total": 0, "last_by": "", "play_day": "", "play_exp": 0, "decor": [],
         "coins": 0, "checkin_day": "", "checkin_streak": 0, "lt_day": "", "lt_heartbeat_count": 0,
         "task_day": "", "task_claimed": [], "pet_pos": {}}
    try:
        conn = sqlite3.connect(DB_PATH)
        r = conn.execute("""SELECT exp, fullness, ts, fed_total, last_by, play_day, play_exp, decor,
                             coins, checkin_day, checkin_streak, lt_day, lt_heartbeat_count, task_day, task_claimed, pet_pos
                             FROM pet WHERE room=?""", (room,)).fetchone()
        conn.close()
        if r:
            raw_decor = json.loads(r[7]) if r[7] else []
            p = {"exp": r[0], "fullness": r[1], "ts": r[2], "fed_total": r[3], "last_by": r[4] or "",
                 "play_day": r[5] or "", "play_exp": r[6], "decor": [_normalize_decor(d) for d in raw_decor],
                 "coins": int(r[8] or 0), "checkin_day": r[9] or "", "checkin_streak": int(r[10] or 0),
                 "lt_day": r[11] or "", "lt_heartbeat_count": int(r[12] or 0),
                 "task_day": r[13] or "", "task_claimed": json.loads(r[14]) if r[14] else [],
                 "pet_pos": json.loads(r[15]) if r[15] else {}}
    except Exception as e: log.warning(f"pet_load fail: {e}")
    p["fullness"] = max(0.0, p["fullness"] - max(0.0, now - p["ts"]) / 3600 * PET_DECAY_PER_H)
    p["ts"] = now
    today = time.strftime("%Y-%m-%d")
    if p["task_day"] != today:
        p["task_day"] = today
        p["task_claimed"] = []
    if p["lt_day"] != today:
        p["lt_day"] = today
        p["lt_heartbeat_count"] = 0
    p["task_available"] = compute_task_available(room, p, today)
    return p


def compute_task_available(room, p, today):
    """算出哪些任务现在就能领(还没领过 + 条件已经达成),给任务列表排序用。
    milestone/far_trip 这两个要靠客户端自己的数据判断,这里不算,客户端会自己补上。"""
    claimed = set(p.get("task_claimed", []))
    available = []
    if "checkin" not in claimed:
        available.append("checkin")
    if "streak3" not in claimed and p.get("checkin_day") == today and p.get("checkin_streak", 0) >= 3:
        available.append("streak3")
    if "streak7" not in claimed:
        streak = p.get("checkin_streak", 0)
        if p.get("checkin_day") == today and streak >= 7 and streak % 7 == 0:
            available.append("streak7")
    if "listen_together" not in claimed and p.get("lt_day") == today and p.get("lt_heartbeat_count", 0) * 5 >= LISTEN_TOGETHER_SECS_GOAL:
        available.append("listen_together")
    if "play_game" not in claimed:
        recs = fetch_game_records(room, limit=50)
        if any(time.strftime("%Y-%m-%d", time.localtime(r["ended"])) == today for r in recs):
            available.append("play_game")
    if "steps_goal" not in claimed and any(sp.get("steps", 0) >= STEPS_GOAL for sp in LAST_STEPS.get(room, {}).values()):
        available.append("steps_goal")
    if "diary_today" not in claimed:
        hist = fetch_history(room, limit=50)
        if any(h["type"] == "diary_entry" and time.strftime("%Y-%m-%d", time.localtime(h["ts"])) == today for h in hist):
            available.append("diary_today")
    return available


def _normalize_decor(d):
    """兼容老数据:以前 decor 是纯字符串列表(["plant"]),现在要变成带坐标+房间+缩放+是否摆放的字典。"""
    if isinstance(d, str):
        return {"item": d, "room": "living", "x": DECOR_DEFAULT_XY["x"], "y": DECOR_DEFAULT_XY["y"], "scale": 1.0, "placed": True}
    return {"item": d.get("item", ""), "room": d.get("room", "living"),
            "x": d.get("x", DECOR_DEFAULT_XY["x"]), "y": d.get("y", DECOR_DEFAULT_XY["y"]),
            "scale": d.get("scale", 1.0), "placed": d.get("placed", True)}


def bump_listen_heartbeat(room):
    """一起听每 5 秒一条心跳,攒够 LISTEN_TOGETHER_SECS_GOAL 就能领"一起听歌"任务。"""
    now = time.time()
    p = pet_load(room, now)
    p["lt_heartbeat_count"] = p.get("lt_heartbeat_count", 0) + 1
    pet_save(room, p)


def pet_save(room, p):
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.execute("""INSERT OR REPLACE INTO pet
                     (room, exp, fullness, ts, fed_total, last_by, play_day, play_exp, decor,
                      coins, checkin_day, checkin_streak, lt_day, lt_heartbeat_count, task_day, task_claimed, pet_pos)
                     VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                     (room, p["exp"], p["fullness"], p["ts"], p["fed_total"], p["last_by"], p["play_day"], p["play_exp"],
                      json.dumps(p.get("decor", [])), p.get("coins", 0), p.get("checkin_day", ""), p.get("checkin_streak", 0),
                      p.get("lt_day", ""), p.get("lt_heartbeat_count", 0), p.get("task_day", ""),
                      json.dumps(p.get("task_claimed", [])), json.dumps(p.get("pet_pos", {}))))
        conn.commit(); conn.close()
    except Exception as e: log.warning(f"pet_save fail: {e}")


def pet_msg(p, **extra):
    return {"type": "pet_state", "exp": int(p["exp"]), "fullness": round(p["fullness"], 1),
            "fed_total": p["fed_total"], "last_by": p["last_by"], "decor": p.get("decor", []),
            "coins": int(p.get("coins", 0)), "checkin_streak": p.get("checkin_streak", 0),
            "task_claimed": p.get("task_claimed", []), "task_available": p.get("task_available", []),
            "pet_pos": p.get("pet_pos", {}), "ts": time.time(), **extra}


async def handle_pet(room, sender, msg, ws):
    """pet_get / pet_feed / pet_play。状态存服务端,两个人喂的是同一只小宸。"""
    t = msg.get("type")
    now = time.time()
    p = pet_load(room, now)
    if t == "pet_feed":
        item = PET_ITEMS.get(str(msg.get("item", "")))
        if not item:
            return
        if p["fullness"] >= PET_FULL_LIMIT:
            await ws.send(json.dumps(pet_msg(p, reject="full"), ensure_ascii=False))
            return
        full_gain, exp_gain = item
        if p["fullness"] < 30:
            exp_gain = int(exp_gain * 1.5)   # 饿坏了再喂,吃得更香
        p["fullness"] = min(100.0, p["fullness"] + full_gain)
        p["exp"] += exp_gain
        p["fed_total"] += 1
        p["last_by"] = sender
        pet_save(room, p)
        log.info(f"[{room}] {sender} 喂了小宸 {msg.get('item')} +{exp_gain}exp -> {p['exp']}")
        await broadcast(room, pet_msg(p, event={"by": sender, "item": msg.get("item"), "exp": exp_gain}))
    elif t == "pet_buy_decor":
        key = str(msg.get("item", ""))
        decor_room = str(msg.get("room", "living"))
        if decor_room not in DECOR_ROOMS: decor_room = "living"
        cost = DECOR_CATALOG.get(decor_room, {}).get(key)
        already_owned = any(d["item"] == key and d["room"] == decor_room for d in p.get("decor", []))
        if cost is None or already_owned:
            await ws.send(json.dumps(pet_msg(p, reject="decor_invalid"), ensure_ascii=False))
            return
        if p.get("coins", 0) < cost:
            await ws.send(json.dumps(pet_msg(p, reject="decor_not_enough_coins"), ensure_ascii=False))
            return
        p["coins"] -= cost
        p["decor"] = p.get("decor", []) + [{"item": key, "room": decor_room, "scale": 1.0, "placed": True, **DECOR_DEFAULT_XY}]
        pet_save(room, p)
        log.info(f"[{room}] {sender} 买了装饰 {key} -{cost}金币")
        await broadcast(room, pet_msg(p, event={"by": sender, "bought_decor": key}))
    elif t == "pet_move_decor":
        key = str(msg.get("item", ""))
        decor_room = str(msg.get("room", "living"))
        if decor_room not in DECOR_ROOMS: decor_room = "living"
        try:
            x = max(0, min(380, float(msg.get("x", 0))))
            y = max(0, min(560, float(msg.get("y", 0))))
            scale = max(0.5, min(2.0, float(msg.get("scale", 1.0))))
        except (TypeError, ValueError):
            return
        placed = bool(msg.get("placed", True))
        found = False
        for d in p.get("decor", []):
            if d["item"] == key and d["room"] == decor_room:
                d["x"], d["y"], d["scale"], d["placed"] = x, y, scale, placed
                found = True
                break
        if not found:
            return
        pet_save(room, p)
        await broadcast(room, pet_msg(p, event={"by": sender, "moved_decor": key}))
    elif t == "pet_play":
        today = time.strftime("%Y-%m-%d")
        if p["play_day"] != today:
            p["play_day"], p["play_exp"] = today, 0
        n = max(0, min(5, PET_PLAY_DAILY_CAP - p["play_exp"]))
        if n > 0:
            p["play_exp"] += n
            p["exp"] += n
            pet_save(room, p)
            await broadcast(room, pet_msg(p, event={"by": sender, "play": n}))
        else:
            await ws.send(json.dumps(pet_msg(p), ensure_ascii=False))
    elif t == "pet_move_self":
        decor_room = str(msg.get("room", "living"))
        if decor_room not in DECOR_ROOMS: decor_room = "living"
        try:
            x = max(0, min(380, float(msg.get("x", 0))))
            y = max(0, min(560, float(msg.get("y", 0))))
        except (TypeError, ValueError):
            return
        placed = bool(msg.get("placed", True))
        pet_pos = p.get("pet_pos", {})
        pet_pos[decor_room] = {"x": x, "y": y, "placed": placed}
        p["pet_pos"] = pet_pos
        pet_save(room, p)
        await broadcast(room, pet_msg(p, event={"by": sender, "moved_self": decor_room}))
    elif t == "pet_claim_task":
        task = str(msg.get("task", ""))
        info = COIN_TASKS.get(task)
        today = time.strftime("%Y-%m-%d")
        if not info:
            await ws.send(json.dumps(pet_msg(p, reject="task_invalid"), ensure_ascii=False))
            return
        claimed = set(p.get("task_claimed", []))
        if task in claimed:
            await ws.send(json.dumps(pet_msg(p, reject="task_already_claimed"), ensure_ascii=False))
            return
        ok = False
        if task == "checkin":
            if p.get("checkin_day") != today:
                from datetime import date, timedelta
                yesterday = (date.today() - timedelta(days=1)).strftime("%Y-%m-%d")
                streak = (p.get("checkin_streak", 0) + 1) if p.get("checkin_day") == yesterday else 1
                p["checkin_day"] = today
                p["checkin_streak"] = streak
                ok = True
        elif task == "streak3":
            ok = p.get("checkin_day") == today and p.get("checkin_streak", 0) >= 3
        elif task == "streak7":
            streak = p.get("checkin_streak", 0)
            ok = p.get("checkin_day") == today and streak >= 7 and streak % 7 == 0
        elif task == "listen_together":
            ok = p.get("lt_day") == today and p.get("lt_heartbeat_count", 0) * 5 >= LISTEN_TOGETHER_SECS_GOAL
        elif task == "play_game":
            recs = fetch_game_records(room, limit=50)
            ok = any(time.strftime("%Y-%m-%d", time.localtime(r["ended"])) == today for r in recs)
        elif task == "steps_goal":
            ok = any(sp.get("steps", 0) >= STEPS_GOAL for sp in LAST_STEPS.get(room, {}).values())
        elif task == "diary_today":
            hist = fetch_history(room, limit=50)
            ok = any(h["type"] == "diary_entry" and time.strftime("%Y-%m-%d", time.localtime(h["ts"])) == today for h in hist)
        elif task == "milestone":
            ok = bool(msg.get("is_milestone"))
        elif task == "far_trip":
            try: ok = float(msg.get("distance_km", 0)) >= FAR_TRIP_KM
            except (TypeError, ValueError): ok = False
        if not ok:
            await ws.send(json.dumps(pet_msg(p, reject="task_not_done"), ensure_ascii=False))
            return
        p["coins"] = p.get("coins", 0) + info["coins"]
        claimed.add(task)
        p["task_claimed"] = list(claimed)
        p["task_available"] = compute_task_available(room, p, today)
        pet_save(room, p)
        log.info(f"[{room}] {sender} 领取任务 {task} +{info['coins']}金币")
        await broadcast(room, pet_msg(p, event={"by": sender, "claimed_task": task, "coins": info["coins"]}))
    else:  # pet_get
        pet_save(room, p)
        await ws.send(json.dumps(pet_msg(p), ensure_ascii=False))


async def handler(ws, path=None):
    try:
        hello_raw = await asyncio.wait_for(ws.recv(), timeout=10)
        hello = json.loads(hello_raw)
        if hello.get("type") != "hello": await ws.close(code=4000); return
        if hello.get("secret") not in ROOM_SECRET: await ws.close(code=4001); return
        room = str(hello.get("room", "default"))
        client_id = str(hello.get("from", ""))
        if not client_id: await ws.close(code=4003); return
    except Exception as e:
        log.warning(f"handshake fail: {e}")
        try: await ws.close(code=4002)
        except: pass
        return

    ROOMS[room][client_id].append(ws)
    LAST_SEEN[room][client_id] = time.time()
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

    for cid, bat in list(LAST_BAT[room].items()):
        if cid != client_id:
            try: await ws.send(json.dumps(bat, ensure_ascii=False))
            except: break

    for cid, st in list(LAST_SCREEN[room].items()):
        if cid != client_id:
            try: await ws.send(json.dumps(st, ensure_ascii=False))
            except: break

    for cid, stx in list(LAST_STATUS[room].items()):
        if cid != client_id:
            try: await ws.send(json.dumps(stx, ensure_ascii=False))
            except: break

    for cid, sp in list(LAST_STEPS[room].items()):
        if cid != client_id:
            try: await ws.send(json.dumps(sp, ensure_ascii=False))
            except: break

    first_conn = (conn_count == 1)
    if first_conn:
        await broadcast(room, {"type":"peer_online","from":client_id,"ts":time.time()}, exclude_cid=client_id)
        for other_cid in list(ROOMS[room].keys()):
            if other_cid != client_id and not is_really_online(room, other_cid):
                await send_push(room, other_cid, "小宸", f"{client_id} 上线啦~")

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
            LAST_SEEN[room][client_id] = msg["ts"]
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
            if t == "battery_update":
                if msg.get("off"):   # 关了电量共享
                    LAST_BAT[room].pop(client_id, None)
                    await broadcast(room, {"type": "battery_update", "from": client_id, "off": True, "ts": msg["ts"]}, exclude_cid=client_id)
                    continue
                try:
                    msg = {"type": "battery_update", "from": client_id, "ts": msg["ts"],
                           "level": max(0, min(100, int(msg.get("level", 0)))), "charging": bool(msg.get("charging"))}
                except (TypeError, ValueError):
                    continue
                LAST_BAT[room][client_id] = msg
                await broadcast(room, msg, exclude_cid=client_id)
                continue
            if t == "screen_time_update":
                try:
                    msg = {"type": "screen_time_update", "from": client_id, "ts": msg["ts"],
                           "today_ms": max(0, int(msg.get("today_ms", 0))), "is_on": bool(msg.get("is_on"))}
                except (TypeError, ValueError):
                    continue
                LAST_SCREEN[room][client_id] = msg
                await broadcast(room, msg, exclude_cid=client_id)
                continue
            if t == "np_update":
                # "一起听"当前播放状态,给只读的NowPlaying小组件用(小组件读不到app内存,只能靠这个轮询)
                if msg.get("off"):
                    LAST_NP[room].pop(client_id, None)
                    await broadcast(room, {"type": "np_update", "from": client_id, "off": True, "ts": msg["ts"]}, exclude_cid=client_id)
                    continue
                out = {"type": "np_update", "from": client_id, "ts": msg["ts"],
                       "title": str(msg.get("title") or "")[:80], "artist": str(msg.get("artist") or "")[:40],
                       "playing": bool(msg.get("playing"))}
                LAST_NP[room][client_id] = out
                await broadcast(room, out, exclude_cid=client_id)
                continue
            if t == "status_text_update":
                text = (msg.get("text") or "").strip()[:60]
                out = {"type": "status_text_update", "from": client_id, "ts": msg["ts"], "text": text}
                LAST_STATUS[room][client_id] = out
                await broadcast(room, out, exclude_cid=client_id)
                continue
            if t == "step_update":
                try: steps = max(0, int(msg.get("steps", 0)))
                except (TypeError, ValueError): continue
                out = {"type": "step_update", "from": client_id, "ts": msg["ts"], "steps": steps}
                LAST_STEPS[room][client_id] = out
                await broadcast(room, out, exclude_cid=client_id)
                continue
            if t == "shopping_add":
                text = (msg.get("text") or "").strip()[:200]
                if not text: continue
                item_id = shopping_add(room, client_id, text)
                out = {"type": "shopping_add", "id": item_id, "text": text, "added_by": client_id,
                       "checked": False, "checked_by": "", "from": client_id, "ts": msg["ts"]}
                await broadcast(room, out)
                continue
            if t == "shopping_toggle":
                try: item_id = int(msg.get("id"))
                except (TypeError, ValueError): continue
                checked = bool(msg.get("checked"))
                shopping_toggle(room, item_id, checked, client_id)
                out = {"type": "shopping_toggle", "id": item_id, "checked": checked,
                       "checked_by": client_id if checked else "", "from": client_id, "ts": msg["ts"]}
                await broadcast(room, out)
                continue
            if t == "shopping_delete":
                try: item_id = int(msg.get("id"))
                except (TypeError, ValueError): continue
                shopping_delete(room, item_id)
                await broadcast(room, {"type": "shopping_delete", "id": item_id, "from": client_id, "ts": msg["ts"]})
                continue
            if t == "game_record":
                store_game_record(room, client_id, msg)
                continue
            if t == "mood_set":
                mood = msg.get("mood")
                if mood not in MOOD_VALUES: continue
                date_str = msg.get("date") or time.strftime("%Y-%m-%d", time.localtime(msg["ts"]))
                mood_set(room, client_id, date_str, mood)
                await broadcast(room, {"type": "mood_set", "from": client_id, "ts": msg["ts"], "date": date_str, "mood": mood})
                continue
            if t in ("pet_get", "pet_feed", "pet_play", "pet_buy_decor", "pet_move_decor", "pet_claim_task", "pet_move_self"):
                await handle_pet(room, client_id, msg, ws)
                continue
            if t == "pet_ai_toggle":
                PET_AI_ON[room] = bool(msg.get("on"))
            if t == "lt_cmd" and msg.get("action") == "heartbeat":
                bump_listen_heartbeat(room)  # 一起听心跳计数,凑够时长给"一起听歌"任务解锁,不 continue,照常转发给对方

            # 存历史
            if t and t not in EPHEMERAL_TYPES:
                store_message(room, client_id, t, msg)
                if t == "trail_point":
                    prune_old_trail(room, client_id)

            to = msg.get("to", "*")
            if to == "*":
                await broadcast(room, msg, exclude_cid=client_id)
                if t in PUSH_BROADCAST_TYPES:
                    for other_cid in list(ROOMS[room].keys()):
                        if other_cid != client_id and not is_really_online(room, other_cid):
                            await send_push(room, other_cid, "小宸", PUSH_BROADCAST_TYPES[t])
            else:
                await send_to(room, to, msg)
                if t in PUSH_NOTIFY_TYPES and not is_really_online(room, to):
                    await send_push(room, to, "小宸", PUSH_NOTIFY_TYPES[t])

            if t == "whisper":
                asyncio.create_task(maybe_pet_ai_reply(room, client_id, (msg.get("text") or "").strip()))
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
