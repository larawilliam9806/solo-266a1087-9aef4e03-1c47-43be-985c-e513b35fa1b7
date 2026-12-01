"""aiohttp streaming gateway for customer-service replies.

Behavioural contract
--------------------
* Jobs are processed strictly one at a time by a single worker; extra jobs wait
  in FIFO order.
* A job stops pulling tokens as soon as a stop word matches, exactly like a
  natural end of stream, so the next queued job starts immediately.
* Every generated fragment passes through a streaming stop-word filter.  Text
  that is certainly safe is published at once; a suffix that could still grow
  into a stop word is withheld and, at natural end, flushed.
* Delivery (SSE) is decoupled from generation.  Pausing delivery never pauses
  generation: events keep being appended to the job buffer.  On resume the
  buffer is replayed in order, each fragment exactly once.

History retention
-----------------
At most ``MAX_RETAINED_JOBS`` replies are kept in memory.  A terminal job is
only reclaimable once its ``done`` event has actually been delivered to a web
page (or nobody ever subscribed to it) and no subscriber is still streaming
it.  In particular, a job whose delivery was paused -- even one that finished
generating in the background -- is pinned until the page resumes, replays the
missing fragments through the same SSE cursor and receives the terminal
event, so "resume" can never answer "任务不存在".

Cursor protocol
---------------
Every buffered event has a monotonically increasing ``seq`` that is also sent
as the SSE ``id``.  A subscriber resumes with ``Last-Event-ID`` (automatic in
``EventSource``) or ``?after=<seq>`` and receives exactly the events after that
id.  Chunk events additionally carry an ``index`` so the page can de-duplicate
fragments even if it reconnects with a stale cursor.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from aiohttp import web

from .generator import LocalGenerator
from .stopword import StopWordFilter

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

MAX_PROMPT_CHARS = 10_000
MAX_STOP_WORDS = 100
MAX_STOP_WORD_CHARS = 200
HEARTBEAT_SECONDS = 15.0
WAIT_SLICE_SECONDS = 1.0
MAX_RETAINED_JOBS = 200


def _json_response(data, status: int = 200) -> web.Response:
    headers = {"Retry-After": "5"} if status == 503 else None
    return web.json_response(
        data,
        status=status,
        headers=headers,
        dumps=lambda obj: json.dumps(obj, ensure_ascii=False),
    )


def _parse_stop_words(raw) -> list[str]:
    """Accept a list of words, or one word per line / comma-separated text."""
    if raw is None:
        return []
    if isinstance(raw, str):
        words = [part.strip() for part in re.split(r"[\n,，;；]+", raw)]
        words = [word for word in words if word]
    elif isinstance(raw, list):
        words = []
        for item in raw:
            if not isinstance(item, str):
                raise web.HTTPBadRequest(text="stop_words 必须是字符串数组")
            # An empty string is a meaningful stop word: it matches before any
            # text is generated and suppresses the whole reply.
            words.append(item)
    else:
        raise web.HTTPBadRequest(text="stop_words 必须是字符串数组")

    if len(words) > MAX_STOP_WORDS:
        raise web.HTTPBadRequest(text=f"停词最多 {MAX_STOP_WORDS} 个")
    for word in words:
        if len(word) > MAX_STOP_WORD_CHARS:
            raise web.HTTPBadRequest(text=f"单个停词最长 {MAX_STOP_WORD_CHARS} 个字符")
    return words


@dataclass
class Job:
    id: str
    prompt: str
    stop_words: list[str]
    created_at: float
    state: str = "queued"  # queued -> running -> done
    delivery_paused: bool = False
    terminal: bool = False
    reason: str | None = None
    matched: str | None = None
    chunk_count: int = 0
    char_count: int = 0
    subscribers: int = 0
    ever_subscribed: bool = False
    # True once the terminal ``done`` event has been written out to a page.
    # A paused reply that finished in the background stays retained until then.
    done_delivered: bool = False
    events: list[dict] = field(default_factory=list)
    cond: asyncio.Condition = field(default_factory=asyncio.Condition)

    @property
    def reclaimable(self) -> bool:
        """Whether history collection may remove this job.

        Queued/running jobs are never reclaimed.  A terminal job that a page
        has subscribed to is pinned until its ``done`` event has actually been
        written to someone: a connection that drops while delivery is paused
        (or during a browser reconnect) does not count as delivery, because the
        page still owes itself an in-order replay.  An active subscriber also
        pins the job, so a stream that is still open (or reconnecting) can
        never hit "任务不存在".  A job nobody ever subscribed to has no
        buffered delivery to protect and is reclaimable.
        """
        if not self.terminal or self.subscribers > 0:
            return False
        if not self.ever_subscribed:
            return True
        return self.done_delivered

    def snapshot(self) -> dict:
        return {
            "job_id": self.id,
            "state": self.state,
            "paused": self.delivery_paused,
            "reason": self.reason,
            "matched": self.matched,
            "chunk_count": self.chunk_count,
            "char_count": self.char_count,
            "subscribers": self.subscribers,
        }

    def _append_locked(self, event_type: str, data: dict) -> None:
        self.events.append({"seq": len(self.events), "type": event_type, "data": data})
        self.cond.notify_all()

    async def emit_start(self) -> None:
        async with self.cond:
            self.state = "running"
            self._append_locked("start", {"job_id": self.id})

    async def emit_chunk(self, text: str) -> None:
        async with self.cond:
            index = self.chunk_count
            self.chunk_count += 1
            self.char_count += len(text)
            self._append_locked("chunk", {"index": index, "text": text})

    async def finish(self, reason: str, matched: str | None = None) -> None:
        async with self.cond:
            self.state = "done"
            self.reason = reason
            self.matched = matched
            self.terminal = True
            self._append_locked(
                "done",
                {
                    "job_id": self.id,
                    "reason": reason,
                    "matched": matched,
                    "chunk_count": self.chunk_count,
                    "char_count": self.char_count,
                },
            )

    async def set_paused(self, paused: bool) -> bool:
        async with self.cond:
            self.delivery_paused = bool(paused)
            self.cond.notify_all()
            return self.delivery_paused


class RetentionFullError(Exception):
    """Raised when no reply can be retained: the cap is hit and nothing in
    memory is reclaimable.  Already queued jobs keep generating as normal."""


class Gateway:
    def __init__(self, generator, max_retained_jobs: int = MAX_RETAINED_JOBS):
        self.generator = generator
        self.max_retained_jobs = max(1, int(max_retained_jobs))
        self.jobs: dict[str, Job] = {}
        self._queue: asyncio.Queue[Job | None] = asyncio.Queue()
        self._worker: asyncio.Task | None = None

    def start(self) -> None:
        if self._worker is None:
            self._worker = asyncio.create_task(self._run(), name="reply-worker")

    async def stop(self) -> None:
        if self._worker is None:
            return
        self._worker.cancel()
        await asyncio.gather(self._worker, return_exceptions=True)
        self._worker = None
        for job in self.jobs.values():
            if not job.terminal:
                await job.finish("aborted")

    def _prune_jobs(self, need_slots: int = 0) -> int:
        """Drop oldest reclaimable terminal jobs until ``need_slots`` free
        slots exist below the cap.

        Paused-but-undelivered jobs are pinned (see ``Job.reclaimable``), so
        collection never removes a task the page might still resume.
        """
        removed = 0
        for job in list(self.jobs.values()):
            if len(self.jobs) + need_slots <= self.max_retained_jobs:
                break
            if job.reclaimable:
                self.jobs.pop(job.id, None)
                removed += 1
        return removed

    def create_job(self, prompt: str, stop_words: list[str]) -> Job:
        # Collect history first so a fresh request reuses freed space.  When
        # no slot can be freed every retained job is pinned (queued/running,
        # or a paused reply whose done event is undelivered): reject the new
        # request instead of evicting anything still needed.
        self._prune_jobs(need_slots=1)
        if len(self.jobs) >= self.max_retained_jobs:
            raise RetentionFullError(self.max_retained_jobs)

        job = Job(
            id=uuid.uuid4().hex[:12],
            prompt=prompt,
            stop_words=stop_words,
            created_at=time.monotonic(),
        )
        self.jobs[job.id] = job
        self._queue.put_nowait(job)
        return job

    def jobs_ahead(self, job: Job) -> int:
        """How many queued or running jobs precede ``job`` in FIFO order."""
        ahead = 0
        for other in self.jobs.values():
            if other is job:
                break
            if other.state in ("queued", "running"):
                ahead += 1
        return ahead

    async def _run(self) -> None:
        while True:
            job = await self._queue.get()
            if job is None:
                return
            try:
                await self._process(job)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - one bad job must not kill the worker
                if not job.terminal:
                    await job.finish("error")
            finally:
                self._queue.task_done()

    async def _process(self, job: Job) -> None:
        await job.emit_start()
        stop_filter = StopWordFilter(job.stop_words)

        if stop_filter.matched:
            # An empty stop word matches before the first token is requested.
            await job.finish("stopword", stop_filter.matched_word)
            return

        stream = self.generator.stream(job.prompt)
        try:
            async for token in stream:
                safe = stop_filter.feed(token)
                if safe:
                    await job.emit_chunk(safe)
                if stop_filter.matched:
                    # Stop pulling tokens immediately; the worker moves on to
                    # the next queued job as soon as this is published.
                    await job.finish("stopword", stop_filter.matched_word)
                    return
            tail = stop_filter.flush()
            if tail:
                await job.emit_chunk(tail)
            await job.finish("natural")
        finally:
            aclose = getattr(stream, "aclose", None)
            if aclose is not None:
                try:
                    await aclose()
                except Exception:  # noqa: BLE001 - best-effort cleanup
                    pass


def _sse_bytes(event: dict) -> bytes:
    payload = json.dumps(event["data"], ensure_ascii=False)
    return f"id: {event['seq']}\nevent: {event['type']}\ndata: {payload}\n\n".encode("utf-8")


def _parse_cursor(request: web.Request) -> int:
    """Return the event seq to resume *after* (0 = from the beginning)."""
    raw = request.headers.get("Last-Event-ID")
    if raw is None:
        raw = request.query.get("after")
    if raw is None:
        return 0
    try:
        return max(0, int(raw) + 1)
    except ValueError:
        return 0


async def _next_event(job: Job, cursor: int) -> tuple[dict | None, bool]:
    """Wait for something to deliver; return (event to send, is_finished).

    Events are returned one at a time so that pausing delivery takes effect
    between fragments rather than for a whole pre-collected batch.
    """
    async with job.cond:
        try:
            await asyncio.wait_for(
                job.cond.wait_for(
                    lambda: (not job.delivery_paused)
                    and (len(job.events) > cursor or job.terminal)
                ),
                timeout=WAIT_SLICE_SECONDS,
            )
        except asyncio.TimeoutError:
            pass

        if job.delivery_paused:
            return None, False
        if cursor < len(job.events):
            return job.events[cursor], False
        if job.terminal:
            return None, True
        return None, False


async def _stream_events(request: web.Request) -> web.StreamResponse:
    gateway: Gateway = request.app[GATEWAY_KEY]
    job = gateway.jobs.get(request.match_info["job_id"])
    if job is None:
        raise web.HTTPNotFound(text="任务不存在")

    response = web.StreamResponse(
        status=200,
        headers={
            "Content-Type": "text/event-stream; charset=utf-8",
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
    await response.prepare(request)
    async with job.cond:
        job.subscribers += 1
        # Once a page has held a stream it is owed an in-order replay, so the
        # job must not be reclaimed before the terminal event reaches it.
        job.ever_subscribed = True

    cursor = _parse_cursor(request)
    last_ping = time.monotonic()
    wrote_done = False
    try:
        await response.write(b"retry: 1000\n\n")
        while True:
            event, finished = await _next_event(job, cursor)
            if event is not None:
                await response.write(_sse_bytes(event))
                cursor = event["seq"] + 1
                last_ping = time.monotonic()
                if event["type"] == "done":
                    # Only a *successful* write of the terminal event counts:
                    # a connection that drops while delivery is paused must not
                    # make this paused reply eligible for collection.
                    wrote_done = True
                continue
            if finished:
                break

            now = time.monotonic()
            if now - last_ping >= HEARTBEAT_SECONDS:
                await response.write(b": ping\n\n")
                last_ping = now
    except (ConnectionResetError, BrokenPipeError, asyncio.IncompleteReadError):
        pass
    finally:
        async with job.cond:
            job.subscribers = max(0, job.subscribers - 1)
            if wrote_done:
                # The page received the terminal event, so history collection
                # may recycle this reply once no stream is attached.
                job.done_delivered = True
        try:
            await response.write_eof()
        except (ConnectionResetError, BrokenPipeError):
            pass

    return response


async def _create_job(request: web.Request) -> web.Response:
    gateway: Gateway = request.app[GATEWAY_KEY]
    try:
        body = await request.json()
    except json.JSONDecodeError:
        raise web.HTTPBadRequest(text="请求体必须是 JSON")
    if not isinstance(body, dict):
        raise web.HTTPBadRequest(text="请求体必须是 JSON 对象")

    prompt = body.get("prompt")
    if not isinstance(prompt, str) or not prompt.strip():
        raise web.HTTPBadRequest(text="prompt 必须是非空字符串")
    if len(prompt) > MAX_PROMPT_CHARS:
        raise web.HTTPBadRequest(text=f"prompt 最长 {MAX_PROMPT_CHARS} 个字符")

    stop_words = _parse_stop_words(body.get("stop_words"))
    try:
        job = gateway.create_job(prompt, stop_words)
    except RetentionFullError as exc:
        # Nothing can be retained: every slot holds a live job or a paused
        # reply that still owes the page its terminal event.  Jobs already in
        # the queue are unaffected and keep generating.
        return _json_response(
            {
                "error": "retention_full",
                "message": "服务暂存已满，请稍后重试（已提交的任务会照常生成）",
                "max_retained_jobs": exc.args[0],
            },
            status=503,
        )
    return _json_response(
        {
            "job_id": job.id,
            "state": job.state,
            "jobs_ahead": gateway.jobs_ahead(job),
            "stream_url": f"/api/jobs/{job.id}/events",
        },
        status=201,
    )


async def _job_status(request: web.Request) -> web.Response:
    gateway: Gateway = request.app[GATEWAY_KEY]
    job = gateway.jobs.get(request.match_info["job_id"])
    if job is None:
        raise web.HTTPNotFound(text="任务不存在")
    data = job.snapshot()
    data["jobs_ahead"] = gateway.jobs_ahead(job)
    return _json_response(data)


async def _set_pause(request: web.Request, paused: bool) -> web.Response:
    gateway: Gateway = request.app[GATEWAY_KEY]
    job = gateway.jobs.get(request.match_info["job_id"])
    if job is None:
        raise web.HTTPNotFound(text="任务不存在")
    actual = await job.set_paused(paused)
    return _json_response({"job_id": job.id, "paused": actual})


async def _pause(request: web.Request) -> web.Response:
    return await _set_pause(request, True)


async def _resume(request: web.Request) -> web.Response:
    return await _set_pause(request, False)


async def _index(_request: web.Request) -> web.StreamResponse:
    return web.FileResponse(STATIC_DIR / "index.html")


async def _healthz(_request: web.Request) -> web.Response:
    return web.json_response({"status": "ok"})


GENERATOR_KEY: web.AppKey = web.AppKey("generator", object)
GATEWAY_KEY: web.AppKey = web.AppKey("gateway", Gateway)


def create_app(generator=None, max_retained_jobs: int | None = None) -> web.Application:
    if max_retained_jobs is None:
        try:
            max_retained_jobs = int(os.environ.get("MAX_RETAINED_JOBS", str(MAX_RETAINED_JOBS)))
        except ValueError:
            max_retained_jobs = MAX_RETAINED_JOBS
    app = web.Application(client_max_size=64 * 1024)
    app[GENERATOR_KEY] = generator or LocalGenerator.from_env()

    async def _ctx(application: web.Application):
        gateway = Gateway(
            application[GENERATOR_KEY],
            max_retained_jobs=max_retained_jobs,
        )
        application[GATEWAY_KEY] = gateway
        gateway.start()
        try:
            yield
        finally:
            await gateway.stop()

    app.cleanup_ctx.append(_ctx)
    app.router.add_get("/", _index)
    app.router.add_get("/healthz", _healthz)
    app.router.add_static("/static/", STATIC_DIR)
    app.router.add_post("/api/jobs", _create_job)
    app.router.add_get("/api/jobs/{job_id}", _job_status)
    app.router.add_get("/api/jobs/{job_id}/events", _stream_events)
    app.router.add_post("/api/jobs/{job_id}/pause", _pause)
    app.router.add_post("/api/jobs/{job_id}/resume", _resume)
    return app


def main() -> None:
    import logging

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    port = int(os.environ.get("PORT", "8080"))
    web.run_app(create_app(), host="0.0.0.0", port=port, print=None)


if __name__ == "__main__":
    main()
