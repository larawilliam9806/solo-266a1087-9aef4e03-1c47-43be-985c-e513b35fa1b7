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
    return web.json_response(
        data, status=status, dumps=lambda obj: json.dumps(obj, ensure_ascii=False)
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
    events: list[dict] = field(default_factory=list)
    cond: asyncio.Condition = field(default_factory=asyncio.Condition)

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


class Gateway:
    def __init__(self, generator):
        self.generator = generator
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

    def create_job(self, prompt: str, stop_words: list[str]) -> Job:
        job = Job(
            id=uuid.uuid4().hex[:12],
            prompt=prompt,
            stop_words=stop_words,
            created_at=time.monotonic(),
        )
        self.jobs[job.id] = job
        self._queue.put_nowait(job)
        self._prune_jobs()
        return job

    def _prune_jobs(self, keep: int = MAX_RETAINED_JOBS) -> None:
        excess = len(self.jobs) - keep
        if excess <= 0:
            return
        for job_id in [job.id for job in self.jobs.values() if job.terminal][:excess]:
            self.jobs.pop(job_id, None)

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

    cursor = _parse_cursor(request)
    last_ping = time.monotonic()
    try:
        await response.write(b"retry: 1000\n\n")
        while True:
            event, finished = await _next_event(job, cursor)
            if event is not None:
                await response.write(_sse_bytes(event))
                cursor = event["seq"] + 1
                last_ping = time.monotonic()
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
    job = gateway.create_job(prompt, stop_words)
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


async def _gateway_ctx(app: web.Application):
    gateway = Gateway(app[GENERATOR_KEY])
    app[GATEWAY_KEY] = gateway
    gateway.start()
    try:
        yield
    finally:
        await gateway.stop()


GENERATOR_KEY: web.AppKey = web.AppKey("generator", object)
GATEWAY_KEY: web.AppKey = web.AppKey("gateway", Gateway)


def create_app(generator=None) -> web.Application:
    app = web.Application(client_max_size=64 * 1024)
    app[GENERATOR_KEY] = generator or LocalGenerator.from_env()
    app.cleanup_ctx.append(_gateway_ctx)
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
