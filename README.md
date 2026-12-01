# 客服回复流式网关

aiohttp 实现的流式回复网关：本地逐 token 生成客服回复，通过 SSE 推送到网页；
支持**跨片段停词截断**、**一次只生成一条回复**、**暂停接收但不暂停生成**、**恢复后按序补齐且每段只出现一次**。

```
.
├── app/
│   ├── server.py          # aiohttp 应用、任务队列、单 worker、SSE
│   ├── stopword.py        # 跨片段停词过滤器（有状态）
│   ├── generator.py       # 本地逐 token 生成器（离线、确定性）
│   └── static/index.html  # 网页：填停词、发起生成、暂停/恢复接收
├── tests/                 # pytest 单元 + 集成测试
├── scripts/
│   ├── live_check.py      # 对运行中的服务做端到端检查
│   └── ui_check.mjs       # 无浏览器跑网页脚本的逻辑检查（Node）
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

## 启动（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8080
```

可用环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `GATEWAY_PORT` | `8080` | 宿主机端口 |
| `TOKEN_DELAY_MS` | `35` | 本地生成器每个 token 的间隔，便于观察流式效果 |
| `MAX_RETAINED_JOBS` | `200` | 内存中最多保留的回复条数（含排队/生成/暂停中） |

不用 Docker 时：

```bash
pip install -r requirements.txt
python -m app.server          # PORT=8080 TOKEN_DELAY_MS=35
```

## 行为约定

1. **单条生成**：所有请求进入 FIFO 队列，由唯一 worker 串行处理，页面上其余任务显示“排队中”。
2. **跨片段停词**：每个 token 都经过有状态的过滤器。只有当一段后缀**确定不可能**再组成停词时才立即送出；
   可能是停词前缀的后缀被暂时扣住，自然结束时补发。
3. **命中停词**：从停词第一个字符起的文字一律不发送；服务端**立即停止向生成器取新 token**，
   与自然结束一样释放 worker，下一条排队任务马上开跑。
4. **暂停接收**：暂停只作用于 SSE 投递。生成继续跑完并写入任务缓冲区；
   恢复后从断开处按序补齐，事件带递增 `seq` 与片段 `index`，网页据此去重，保证每段只显示一次。
5. **断线/刷新**：`EventSource` 自动带 `Last-Event-ID` 重连；也可用 `?after=<seq>` 手动续传。
6. **历史回收**：内存最多保留 `MAX_RETAINED_JOBS`（默认 200）条回复。排队/生成中的任务永不回收；
   已结束的任务只有在其 `done` 结束事件**真正送达过网页**、且没有活动 SSE 连接时才可回收。
   因此暂停期间在后台生成完毕的回复会被一直钉住，恢复或重连沿用 SSE 游标补齐，绝不出现「任务不存在」；
   从无网页订阅过的结束任务可直接回收。
7. **暂存满额**：有空闲槽位或有可回收历史时正常接单；若全部槽位都被钉住（活跃任务，或结束事件尚未送达的暂停回复），
   `POST /api/jobs` 返回 `503`（`error: retention_full`）并在网页提示稍后重试；已经入队的任务不受影响、照常生成。

### HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/api/jobs` | `{"prompt": "...", "stop_words": ["..."]}`；`stop_words` 也接受换行/逗号分隔的字符串。暂存满且无可回收历史时返回 `503`（`error: retention_full`） |
| `GET` | `/api/jobs/{id}` | 状态：`state`、`paused`、`reason`、`matched`、`chunk_count` 等 |
| `GET` | `/api/jobs/{id}/events` | SSE：`start` / `chunk` / `done`，每事件带 `id: <seq>` |
| `POST` | `/api/jobs/{id}/pause` | 暂停投递（生成继续） |
| `POST` | `/api/jobs/{id}/resume` | 恢复投递并补齐 |
| `GET` | `/healthz` | 健康检查 |

停词按**字面、区分大小写**匹配；空字符串停词会在生成第一个 token 前命中，整条回复都不发送。

## 测试

```bash
python -m pytest                                  # 单元 + 集成（aiohttp test server）
python -m app.server &                            # 或 docker compose up
python scripts/live_check.py http://127.0.0.1:8080
node scripts/ui_check.mjs http://127.0.0.1:8080   # 可选：网页逻辑
```
