"""Live end-to-end check against a running gateway (not part of pytest).

Usage: python3 scripts/live_check.py [base_url]
"""

import asyncio
import json
import sys
import time

import aiohttp

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8099"


async def create(session, prompt, stop_words):
    async with session.post(
        f"{BASE}/api/jobs", json={"prompt": prompt, "stop_words": stop_words}
    ) as resp:
        assert resp.status == 201, await resp.text()
        return await resp.json()


async def read_events(session, job_id, *, pause_now=None, hold=None, label=""):
    """Consume a job stream.  ``pause_now`` = (chunks_seen, hold_seconds) pauses
    delivery once enough chunks arrived, then resumes automatically."""
    chunks = []
    done = None
    seen_seq = -1
    pause_task = None
    url = f"{BASE}/api/jobs/{job_id}/events"
    async with session.get(url) as resp:
        assert resp.status == 200
        buffer = ""
        event = {}
        async for raw in resp.content:
            text = raw.decode("utf-8")
            buffer += text
            while "\n\n" in buffer:
                frame, buffer = buffer.split("\n\n", 1)
                ev = {"event": "message", "data": "", "id": None}
                for line in frame.split("\n"):
                    if line.startswith("event: "):
                        ev["event"] = line[7:]
                    elif line.startswith("data: "):
                        ev["data"] += line[6:]
                    elif line.startswith("id: "):
                        ev["id"] = int(line[4:])
                if not ev["data"]:
                    continue
                data = json.loads(ev["data"])
                if ev["event"] == "chunk":
                    chunks.append(data["text"])
                if ev["id"] is not None:
                    seen_seq = ev["id"]
                if pause_now is not None and pause_task is None and len(chunks) >= pause_now[0]:
                    trigger_chunks = pause_now[0]
                    hold_seconds = pause_now[1]

                    async def do_pause_resume():
                        async with session.post(f"{BASE}/api/jobs/{job_id}/pause"):
                            pass
                        # While paused, generation must keep running.
                        await asyncio.sleep(hold_seconds)
                        async with session.post(f"{BASE}/api/jobs/{job_id}/resume"):
                            pass

                    pause_task = asyncio.create_task(do_pause_resume())
                    pause_task.trigger_chunks = trigger_chunks
                if ev["event"] == "done":
                    done = data
    return "".join(chunks), done


async def status(session, job_id):
    async with session.get(f"{BASE}/api/jobs/{job_id}") as resp:
        return await resp.json()


async def main():
    checks = []
    async with aiohttp.ClientSession() as session:

        # 1. natural end, no stop words
        job = await create(session, "我想申请退款", [])
        text, done = await read_events(session, job["job_id"])
        checks.append(("自然结束正文非空", bool(text), text[:24] + "…"))
        checks.append(("自然结束原因", done["reason"] == "natural", done["reason"]))

        # 2. stop word in the middle of a known reply, short enough to be split
        #    across tokens by the local generator's 1-3 char fragments.
        job = await create(session, "我想申请退款", ["工作日"])
        text, done = await read_events(session, job["job_id"])
        checks.append(("停词截断", "工作日" not in text and done["reason"] == "stopword", done.get("matched")))
        checks.append(("停词后无正文", text == "您好，退款申请提交后一般会在 1-3 个", text))

        # 3. single-character stop word cut mid-sentence
        job = await create(session, "我想申请退款", ["银行"])
        text, done = await read_events(session, job["job_id"])
        checks.append(("单字起停词截断", "银行" not in text and done["reason"] == "stopword", repr(text[-12:])))

        # 4. stop word that never occurs → whole reply natural
        job = await create(session, "物流", ["绝不出现的词"])
        text, done = await read_events(session, job["job_id"])
        checks.append(("未命中停词全文送出", done["reason"] == "natural" and "包裹" in text, len(text)))

        # 5. pause/resume mid-stream actually delivers everything, once
        job = await create(session, "我想申请退款", [])
        full_text, _ = await read_events(session, job["job_id"])
        job = await create(session, "我想申请退款", [])
        paused_text, done = await read_events(
            session, job["job_id"], pause_now=(3, 0.8)
        )
        checks.append(("暂停后恢复补齐一致", paused_text == full_text, f"{len(paused_text)}/{len(full_text)}"))

        # 6. queueing: second job waits, both finish, order preserved
        first = await create(session, "物流", [])
        second = await create(session, "发票", [])
        resp = await (await session.get(f"{BASE}/api/jobs/{second['job_id']}")) .json()
        checks.append(("第二条排队", resp["state"] in ("queued", "running") and resp["jobs_ahead"] <= 1, resp))
        t1, d1 = await read_events(session, first["job_id"])
        t2, d2 = await read_events(session, second["job_id"])
        checks.append(("两条依次完成", d1["reason"] == d2["reason"] == "natural", (len(t1), len(t2))))

        # 7. stop word short-circuits: the queued job starts promptly.
        first = await create(session, "我想申请退款", ["您好"])
        started = time.monotonic()
        t1, d1 = await read_events(session, first["job_id"])
        elapsed = time.monotonic() - started
        checks.append(("首词停词立即结束", d1["reason"] == "stopword" and t1 == "" and elapsed < 1.0, f"{elapsed:.2f}s"))

    ok = True
    for name, passed, detail in checks:
        ok = ok and passed
        print(f"{'PASS' if passed else 'FAIL'}  {name}  {detail}")
    print("ALL PASS" if ok else "FAILURES")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
