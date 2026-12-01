import asyncio
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.server import create_app  # noqa: E402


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
    async def _make(scripts, gate_prompt=None, fragment_delay=0.0):
        generator = ScriptedGenerator(
            scripts, gate_prompt=gate_prompt, fragment_delay=fragment_delay
        )
        app = create_app(generator)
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
