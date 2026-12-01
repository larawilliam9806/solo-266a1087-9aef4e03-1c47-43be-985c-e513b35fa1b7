import asyncio
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.server import Job, create_app  # noqa: E402


def _terminal_job(**overrides):
    job = Job(id="x", prompt="p", stop_words=[], created_at=0.0)
    job.terminal = True
    job.state = "done"
    for key, value in overrides.items():
        setattr(job, key, value)
    return job


def test_reclaimable_state_matrix():
    # Live jobs are never reclaimable, no matter what.
    live = Job(id="q", prompt="p", stop_words=[], created_at=0.0)
    assert live.reclaimable is False

    # A finished job nobody ever subscribed to can be collected.
    assert _terminal_job().reclaimable is True

    # Subscribed but the terminal event was never delivered: pinned. This is
    # the paused-reply-finished-in-background case behind the "任务不存在" bug.
    assert _terminal_job(ever_subscribed=True, done_delivered=False).reclaimable is False

    # Delivered, but a stream is still attached: stay pinned until it closes.
    assert _terminal_job(
        ever_subscribed=True, done_delivered=True, subscribers=1
    ).reclaimable is False

    # Delivered and idle: collection is allowed.
    assert _terminal_job(
        ever_subscribed=True, done_delivered=True, subscribers=0
    ).reclaimable is True


class ScriptedGenerator:
    """Generator whose replies are controlled by the test.

    ``scripts`` maps a prompt to its list of fragments.  If ``gate_prompt`` is
    given, the stream for that prompt blocks after its first fragment until
    ``release_gate`` is set, which lets a test freeze one job mid-generation.
    """

    def __init__(self, scripts, gate_prompt=None, fragment_delay=0.0):
        self.scripts = scripts
        self.started = []
        self.finished = []
        self.pulled = {}
        self.gate_prompt = gate_prompt
        self.gate_hit = asyncio.Event()
        self.release_gate = asyncio.Event()
        self.fragment_delay = fragment_delay

    def reply_for(self, prompt):
        return "".join(self.scripts.get(prompt, []))

    async def stream(self, prompt):
        self.started.append(prompt)
        pulled = self.pulled.setdefault(prompt, [])
        for fragment in self.scripts.get(prompt, []):
            pulled.append(fragment)
            yield fragment
            if self.fragment_delay:
                await asyncio.sleep(self.fragment_delay)
            if prompt == self.gate_prompt and len(pulled) == 1:
                self.gate_hit.set()
                await self.release_gate.wait()
        self.finished.append(prompt)


class SSEReader:
    """Minimal SSE parser over an aiohttp response content stream."""

    def __init__(self, response):
        self.response = response
        self.content = response.content
        self._buffer = b""

    def close(self):
        self.response.close()

    async def next_event(self, timeout=5.0):
        async def _read():
            while True:
                separator = self._buffer.find(b"\n\n")
                if separator != -1:
                    raw = self._buffer[:separator]
                    self._buffer = self._buffer[separator + 2 :]
                    return raw
                chunk = await self.content.readany()
                if not chunk:
                    return None
                self._buffer += chunk

        while True:
            raw = await asyncio.wait_for(_read(), timeout=timeout)
            if raw is None:
                return None
            event = {"event": "message", "data": "", "id": None}
            for line in raw.split(b"\n"):
                if line.startswith(b"event: "):
                    event["event"] = line[7:].decode()
                elif line.startswith(b"data: "):
                    event["data"] += line[6:].decode()
                elif line.startswith(b"id: "):
                    event["id"] = int(line[4:])
            if event["data"]:
                event["parsed"] = json.loads(event["data"])
                return event
            # Comment / retry preamble frames carry no data.\n

    async def collect_until_done(self, timeout=10.0):
        events = []
        while True:
            event = await self.next_event(timeout=timeout)
            if event is None:
                break
            events.append(event)
            if event["event"] == "done":
                break
        return events


def chunks_of(events):
    return [event["parsed"]["text"] for event in events if event["event"] == "chunk"]


def done_of(events):
    done = [event for event in events if event["event"] == "done"]
    assert done, f"no done event in {events}"
    return done[-1]["parsed"]


@pytest.fixture
def make_client(aiohttp_client):
    async def _make(scripts, gate_prompt=None, fragment_delay=0.0, max_retained_jobs=None):
        generator = ScriptedGenerator(
            scripts, gate_prompt=gate_prompt, fragment_delay=fragment_delay
        )
        app = create_app(generator, max_retained_jobs=max_retained_jobs)
        client = await aiohttp_client(app)
        return client, generator

    return _make


async def _post_job(client, prompt, stop_words=None):
    response = await client.post(
        "/api/jobs", json={"prompt": prompt, "stop_words": stop_words or []}
    )
    assert response.status == 201, await response.text()
    return await response.json()


async def _status(client, job_id):
    response = await client.get(f"/api/jobs/{job_id}")
    assert response.status == 200
    return await response.json()


async def test_jobs_run_one_at_a_time(make_client):
    client, generator = await make_client(
        {"a": ["A1", "A2"], "b": ["B1"]}, gate_prompt="a"
    )

    first = await _post_job(client, "a")
    second = await _post_job(client, "b")

    await asyncio.wait_for(generator.gate_hit.wait(), timeout=5)
    # The first job is frozen mid-stream, so the second must still be queued.
    assert (await _status(client, first["job_id"]))["state"] == "running"
    status = await _status(client, second["job_id"])
    assert status["state"] == "queued"
    assert status["jobs_ahead"] == 1
    assert generator.started == ["a"]

    generator.release_gate.set()
    reader = SSEReader(await client.get(second["stream_url"]))
    events = await reader.collect_until_done()
    assert "".join(chunks_of(events)) == "B1"
    assert generator.started == ["a", "b"]


async def test_stop_word_truncates_across_fragments_and_stops_generation(make_client):
    # "BC" is spread over fragments "xA", "B", "CD", "y".
    client, generator = await make_client({"p": ["xA", "B", "CD", "y"]})
    job = await _post_job(client, "p", ["BC"])

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()

    assert "".join(chunks_of(events)) == "xA"
    done = done_of(events)
    assert done["reason"] == "stopword"
    assert done["matched"] == "BC"
    # No token after the match was pulled, and the stream was not exhausted.
    assert generator.pulled["p"] == ["xA", "B", "CD"]
    assert generator.finished == []


async def test_prefix_held_back_and_flushed_on_natural_end(make_client):
    # "ab" is a proper prefix of "abc" but never completes, so it must be
    # released only at natural end.
    client, _generator = await make_client({"p": ["x", "ab"]})
    job = await _post_job(client, "p", ["abc"])

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()

    chunk_events = [event for event in events if event["event"] == "chunk"]
    assert [event["parsed"]["text"] for event in chunk_events] == ["x", "ab"]
    assert [event["parsed"]["index"] for event in chunk_events] == [0, 1]
    done = done_of(events)
    assert done["reason"] == "natural"
    assert done["matched"] is None


async def test_nothing_that_could_complete_stop_word_is_published_early(make_client):
    # Stop word "hello" arrives one character at a time: no chunk may be sent
    # before the decision is known, and then it matches.
    client, _generator = await make_client({"p": ["he", "l", "l", "o", "!"]})
    job = await _post_job(client, "p", ["hello"])

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()

    assert chunks_of(events) == []
    done = done_of(events)
    assert done["reason"] == "stopword"
    assert done["matched"] == "hello"


async def test_empty_stop_word_matches_before_generation(make_client):
    client, generator = await make_client({"p": ["text"]})
    job = await _post_job(client, "p", [""])

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()

    assert chunks_of(events) == []
    assert generator.started == []
    assert done_of(events)["reason"] == "stopword"


async def test_stop_word_match_lets_queued_job_start_immediately(make_client):
    client, generator = await make_client(
        {"first": ["ok ", "STOP", "late"], "second": ["next"]}
    )
    job_ids = {
        "first": (await _post_job(client, "first", ["STOP"]))["job_id"],
        "second": (await _post_job(client, "second"))["job_id"],
    }
    second = {"stream_url": f"/api/jobs/{job_ids['second']}/events"}

    events = await SSEReader(await client.get(second["stream_url"])).collect_until_done()

    assert "".join(chunks_of(events)) == "next"
    assert generator.pulled["first"] == ["ok ", "STOP"]
    assert generator.started == ["first", "second"]

    first_id = job_ids["first"]
    first_status = await _status(client, first_id)
    assert first_status["state"] == "done"
    assert first_status["reason"] == "stopword"
    assert generator.finished == ["second"]


async def test_pause_keeps_generating_and_resume_replays_in_order(make_client):
    fragments = ["alpha ", "beta ", "gamma ", "delta"]
    client, _generator = await make_client({"p": fragments}, fragment_delay=0.06)
    job = await _post_job(client, "p")
    job_id = job["job_id"]

    reader = SSEReader(await client.get(job["stream_url"]))
    first = await reader.next_event()
    while first["event"] != "chunk":
        first = await reader.next_event(timeout=5)
    assert first["event"] == "chunk"

    pause = await client.post(f"/api/jobs/{job_id}/pause")
    assert pause.status == 200
    assert (await pause.json())["paused"] is True

    # Generation keeps going while delivery is paused.
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 5
    while True:
        status = await _status(client, job_id)
        if status["state"] == "done":
            break
        assert loop.time() < deadline, "generation stalled by pause"
        await asyncio.sleep(0.05)
    assert status["paused"] is True
    assert status["chunk_count"] == len(fragments)

    # Delivery really is gated: nothing reaches any subscriber while paused,
    # even though the whole reply is already in the buffer.
    with pytest.raises(asyncio.TimeoutError):
        await reader.next_event(timeout=0.6)
    other = SSEReader(await client.get(job["stream_url"] + f"?after={first['id']}"))
    with pytest.raises(asyncio.TimeoutError):
        await other.next_event(timeout=0.6)

    resume = await client.post(f"/api/jobs/{job_id}/resume")
    assert resume.status == 200
    assert (await resume.json())["paused"] is False

    rest = await reader.collect_until_done()
    combined = first["parsed"]["text"] + "".join(chunks_of(rest))
    assert combined == "".join(fragments)
    indices = [first["parsed"]["index"]] + [
        event["parsed"]["index"] for event in rest if event["event"] == "chunk"
    ]
    assert indices == list(range(len(fragments)))
    assert done_of(rest)["reason"] == "natural"

    # A second subscriber that connected during the pause gets exactly the
    # fragments after its own cursor, each once.
    other_rest = await other.collect_until_done()
    other_indices = [
        event["parsed"]["index"] for event in other_rest if event["event"] == "chunk"
    ]
    assert other_indices == list(range(1, len(fragments)))
    assert "".join(chunks_of(other_rest)) == "".join(fragments)[len(first["parsed"]["text"]):]


async def test_pause_before_subscribing_holds_back_finished_job(make_client):
    """A job may finish while delivery is paused; subscribers still get every
    fragment, in order, only after resuming."""
    client, _generator = await make_client({"p": ["a", "b"]})
    job = await _post_job(client, "p")
    job_id = job["job_id"]

    await client.post(f"/api/jobs/{job_id}/pause")
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 5
    while True:
        status = await _status(client, job_id)
        if status["state"] == "done":
            break
        assert loop.time() < deadline
        await asyncio.sleep(0.05)
    assert status["paused"] is True

    reader = SSEReader(await client.get(job["stream_url"]))
    with pytest.raises(asyncio.TimeoutError):
        await reader.next_event(timeout=0.6)

    await client.post(f"/api/jobs/{job_id}/resume")
    rest = await reader.collect_until_done()
    assert "".join(chunks_of(rest)) == "ab"
    assert done_of(rest)["reason"] == "natural"


async def test_reconnect_replays_only_missing_fragments_once(make_client):
    fragments = ["one ", "two ", "three ", "four"]
    client, _generator = await make_client({"p": fragments})
    job = await _post_job(client, "p")

    reader = SSEReader(await client.get(job["stream_url"]))
    seen = []
    while len(seen) < 2:
        event = await reader.next_event(timeout=5)
        assert event is not None
        if event["event"] == "chunk":
            seen.append(event)

    # Simulate a page reload: the old stream is abandoned and the page
    # reconnects with its cursor.
    reader.close()
    await asyncio.sleep(0.4)

    last_seq = seen[-1]["id"]
    resumed = SSEReader(await client.get(job["stream_url"] + f"?after={last_seq}"))
    events = await resumed.collect_until_done()
    texts = chunks_of(events)
    combined = "".join(item["parsed"]["text"] for item in seen) + "".join(texts)
    assert combined == "".join(fragments)
    indices = [item["parsed"]["index"] for item in seen] + [
        event["parsed"]["index"] for event in events if event["event"] == "chunk"
    ]
    assert indices == list(range(len(fragments)))
    assert done_of(events)["reason"] == "natural"


async def test_last_event_id_header_is_honoured(make_client):
    client, _generator = await make_client({"p": ["a", "b", "c"]})
    job = await _post_job(client, "p")
    reader = SSEReader(await client.get(job["stream_url"]))
    first = await reader.next_event()
    while first["event"] != "chunk":
        first = await reader.next_event(timeout=5)
    reader.close()

    resumed = await client.get(
        job["stream_url"], headers={"Last-Event-ID": str(first["id"])}
    )
    events = await SSEReader(resumed).collect_until_done()
    assert "".join(chunks_of(events)) == "bc"


async def test_stop_words_accept_newline_string_and_validate_input(make_client):
    client, _generator = await make_client({"p": ["abc"]})
    response = await client.post(
        "/api/jobs", json={"prompt": "p", "stop_words": "b\nc，zzz"}
    )
    assert response.status == 201
    job = await response.json()

    events = await SSEReader(await client.get(job["stream_url"])).collect_until_done()
    assert "".join(chunks_of(events)) == "a"
    assert done_of(events)["matched"] == "b"

    bad = await client.post("/api/jobs", json={"prompt": "p", "stop_words": [1]})
    assert bad.status == 400
    empty = await client.post("/api/jobs", json={"prompt": "   "})
    assert empty.status == 400
    unknown = await client.get("/api/jobs/nope")
    assert unknown.status == 404
    unknown_stream = await client.get("/api/jobs/nope/events")
    assert unknown_stream.status == 404


async def test_stop_word_and_pause_together(make_client):
    """Pausing during a run that later hits a stop word still replays only the
    safe text, in order, and marks the job as stop-word terminated."""
    client, generator = await make_client(
        {"p": ["keep ", "this ", "SEC", "RET", "tail"]}
    )
    job = await _post_job(client, "p", ["SECRET"])
    reader = SSEReader(await client.get(job["stream_url"]))
    first = await reader.next_event()
    while first["event"] != "chunk":
        first = await reader.next_event(timeout=5)

    await client.post(f"/api/jobs/{job['job_id']}/pause")
    await asyncio.sleep(0.3)
    status = await _status(client, job["job_id"])
    assert status["state"] == "done"
    assert status["reason"] == "stopword"
    await client.post(f"/api/jobs/{job['job_id']}/resume")

    rest = await reader.collect_until_done()
    combined = first["parsed"]["text"] + "".join(chunks_of(rest))
    assert combined == "keep this "
    assert done_of(rest)["matched"] == "SECRET"
    assert generator.pulled["p"] == ["keep ", "this ", "SEC", "RET"]


async def _drain(client, job):
    reader = SSEReader(await client.get(job["stream_url"]))
    return await reader.collect_until_done()


async def test_delivered_terminal_jobs_are_reclaimed_to_make_room(make_client):
    client, _gen = await make_client({"p": ["a"]}, max_retained_jobs=3)

    jobs = [await _post_job(client, "p") for _ in range(3)]
    for job in jobs:
        await _drain(client, job)

    # Three fully delivered terminal jobs sit at the cap; a new post must evict
    # the oldest one instead of failing.
    fourth = await _post_job(client, "p")
    await _drain(client, fourth)
    gone = await client.get(f"/api/jobs/{jobs[0]['job_id']}")
    assert gone.status == 404
    # The newest three survive.
    for job in jobs[1:] + [fourth]:
        assert (await _status(client, job["job_id"]))["state"] == "done"


async def test_terminal_job_without_subscriber_is_reclaimable(make_client):
    client, _gen = await make_client({"p": ["a"]}, max_retained_jobs=2)
    orphan = await _post_job(client, "p")  # nobody ever opens its SSE stream
    for _ in range(20):
        if (await _status(client, orphan["job_id"]))["state"] == "done":
            break
        await asyncio.sleep(0.05)

    # Fill the cap with delivered jobs; further posts recycle the orphan.
    for _ in range(2):
        job = await _post_job(client, "p")
        await _drain(client, job)
    extra = await _post_job(client, "p")
    await _drain(client, extra)
    assert (await client.get(f"/api/jobs/{orphan['job_id']}")).status == 404


async def test_paused_finished_job_is_pinned_until_done_event_delivered(make_client):
    """The reported bug: a reply paused and finished in the background must not
    be collected, so resume/reconnect never returns 任务不存在 -- even when the
    SSE connection drops while delivery is paused."""
    client, _gen = await make_client(
        {"p": ["one ", "two ", "three"]}, fragment_delay=0.08, max_retained_jobs=2
    )
    paused_job = await _post_job(client, "p")
    paused_id = paused_job["job_id"]
    reader = SSEReader(await client.get(paused_job["stream_url"]))
    first = await reader.next_event()
    while first["event"] != "chunk":
        first = await reader.next_event(timeout=5)

    # Pause before the small client read buffer can fill, then drop the stream:
    # this mirrors a page that pauses delivery and loses the connection.
    await client.post(f"/api/jobs/{paused_id}/pause")
    reader.close()
    for _ in range(60):
        status = await _status(client, paused_id)
        if status["state"] == "done":
            break
        await asyncio.sleep(0.05)
    assert status["state"] == "done" and status["paused"] is True

    # Fill the store with other delivered jobs; their posts trigger recycling,
    # but the paused, never-fully-delivered reply stays pinned.
    for _ in range(2):
        other = await _post_job(client, "p")
        await _drain(client, other)
    assert (await _status(client, paused_id))["state"] == "done"

    # Resume and reconnect exactly like the page: cursor replays the missing
    # tail in order and the terminal event is delivered once.
    await client.post(f"/api/jobs/{paused_id}/resume")
    resumed = SSEReader(
        await client.get(paused_job["stream_url"] + f"?after={first['id']}")
    )
    rest = await resumed.collect_until_done()
    combined = first["parsed"]["text"] + "".join(chunks_of(rest))
    assert combined == "one two three"
    assert done_of(rest)["reason"] == "natural"

    # Now that the page holds the done event the job is reclaimable: filling
    # the store again eventually recycles it.
    for _ in range(3):
        job = await _post_job(client, "p")
        await _drain(client, job)
    assert (await client.get(f"/api/jobs/{paused_id}")).status == 404


async def test_resume_after_reconnect_uses_cursor_and_shows_each_chunk_once(make_client):
    """Reconnect (with the SSE cursor) while paused: every missing fragment is
    delivered in order and no fragment is duplicated."""
    fragments = ["alpha ", "beta ", "gamma ", "delta"]
    client, _gen = await make_client({"p": fragments}, fragment_delay=0.05)
    job = await _post_job(client, "p")
    job_id = job["job_id"]

    reader = SSEReader(await client.get(job["stream_url"]))
    seen = []
    while len(seen) < 2:
        event = await reader.next_event(timeout=5)
        if event["event"] == "chunk":
            seen.append(event)
    await client.post(f"/api/jobs/{job_id}/pause")
    reader.close()
    # Let generation finish while the page is disconnected and delivery paused.
    for _ in range(60):
        if (await _status(client, job_id))["state"] == "done":
            break
        await asyncio.sleep(0.05)

    # Reconnect exactly like the page's "重连并补齐": last known SSE seq.
    await client.post(f"/api/jobs/{job_id}/resume")
    resumed = SSEReader(
        await client.get(job["stream_url"] + f"?after={seen[-1]['id']}")
    )
    events = await resumed.collect_until_done()
    indices = [item["parsed"]["index"] for item in seen] + [
        event["parsed"]["index"] for event in events if event["event"] == "chunk"
    ]
    assert indices == list(range(len(fragments)))  # in order, none repeated
    text = "".join(item["parsed"]["text"] for item in seen) + "".join(
        chunks_of(events)
    )
    assert text == "".join(fragments)
    assert done_of(events)["reason"] == "natural"


async def test_queued_jobs_are_never_reclaimed_when_full(make_client):
    # A gate freezes the worker on the first job so later jobs stay queued.
    client, _gen = await make_client(
        {"p": ["a", "b"]}, gate_prompt="p", max_retained_jobs=3
    )
    running = await _post_job(client, "p")
    await asyncio.wait_for(_gen.gate_hit.wait(), timeout=5)
    queued = [await _post_job(client, "p") for _ in range(2)]

    # Store is full of live jobs: a new request is rejected with 503, not
    # satisfied by evicting a queued job.
    rejected = await client.post("/api/jobs", json={"prompt": "p", "stop_words": []})
    assert rejected.status == 503
    body = await rejected.json()
    assert body["error"] == "retention_full"
    assert body["max_retained_jobs"] == 3
    for job in [running] + queued:
        assert (await _status(client, job["job_id"]))["state"] in (
            "queued",
            "running",
        )

    _gen.release_gate.set()
    for job in [running] + queued:
        events = await _drain(client, job)
        assert "".join(chunks_of(events)) == "ab"


async def test_full_store_accepts_again_after_history_is_reclaimed(make_client):
    # A gate keeps every retained job live (running/queued), so nothing is
    # reclaimable while the store is full.
    client, gen = await make_client(
        {"p": ["x", "y"]}, gate_prompt="p", max_retained_jobs=2
    )
    first = await _post_job(client, "p")
    await asyncio.wait_for(gen.gate_hit.wait(), timeout=5)
    second = await _post_job(client, "p")  # stays queued: worker is gated

    blocked = await client.post("/api/jobs", json={"prompt": "p", "stop_words": []})
    assert blocked.status == 503
    body = await blocked.json()
    assert body["error"] == "retention_full"

    # Release the worker and drain both jobs; their done events get delivered,
    # freeing reclaimable slots so posting works again.
    gen.release_gate.set()
    await _drain(client, first)
    await _drain(client, second)

    third = await _post_job(client, "p")
    events = await _drain(client, third)
    assert "".join(chunks_of(events)) == "xy"
    # The oldest delivered job was the one recycled.
    assert (await client.get(f"/api/jobs/{first['job_id']}")).status == 404
