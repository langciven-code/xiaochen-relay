# xiaochen-relay

小宸桌宠的联机云中继服务。

两只小宸(郎宸端 + 小玲端)通过它互传消息。

## 用法

Railway 一键部署。设置以下环境变量:

- `PORT` (Railway 自动给)
- `ROOM_SECRET` (房间秘钥,默认 `xiaochen_langchen_xiaoling_7_31_2026`,建议改)

## 健康检查

GET `/health` → 200 OK + `xiaochen-relay alive`

## 消息协议

客户端上行首包:

```json
{"type":"hello","room":"langchen_xiaoling","from":"langchen","secret":"..."}
```

服务端回:

```json
{"type":"hello_ack","room":"...","you":"...","peers":[...]}
```

后续消息:

- `{"type":"ping"}` → `{"type":"pong"}`
- `{"type":"whisper","to":"xiaoling","text":"我爱你"}`
- `{"type":"trigger","to":"xiaoling","action":"hug"}`
- `{"type":"voice_cmd","to":"xiaoling","voice_id":6}`
- 任意 type,`to` 字段决定定向(`"*"` 广播)

离线消息进队列,对端上线自动 flush。

built by Cyber
