from __future__ import annotations

from collections.abc import AsyncGenerator

import anyio
import pytest

from starlette.requests import ClientDisconnect, Request
from starlette.responses import EventStreamResponse, ServerSentEvent
from starlette.types import Message, Scope


def make_scope(headers: list[tuple[bytes, bytes]] | None = None, spec_version: str = "2.0") -> Scope:
    return {
        "type": "http",
        "method": "GET",
        "path": "/",
        "headers": headers or [],
        "asgi": {"spec_version": spec_version},
    }


async def never_disconnects() -> Message:
    # A live connection never delivers an `http.disconnect` message.
    await anyio.Event().wait()
    raise AssertionError("unreachable")  # pragma: no cover


async def event_source(cursor: int | None) -> AsyncGenerator[ServerSentEvent, None]:
    for event_id in range(1, 6):
        yield ServerSentEvent(id=event_id, data=f"message {event_id}")


@pytest.mark.anyio
async def test_event_stream_response_first_connection() -> None:
    scope = make_scope()
    request = Request(scope)
    cursors: list[int | None] = []

    async def factory(cursor: int | None) -> AsyncGenerator[ServerSentEvent, None]:
        cursors.append(cursor)
        async for event in event_source(cursor):
            yield event

    messages: list[Message] = []

    async def send(message: Message) -> None:
        messages.append(message)

    response = EventStreamResponse(request, factory)
    await response(scope, never_disconnects, send)

    assert cursors == [None]
    assert messages[0]["type"] == "http.response.start"
    assert messages[0]["status"] == 200
    assert (b"content-type", b"text/event-stream; charset=utf-8") in messages[0]["headers"]

    bodies = [message["body"] for message in messages if message["type"] == "http.response.body"]
    assert b"".join(bodies) == (
        b"id: 1\r\ndata: message 1\r\n\r\n"
        b"id: 2\r\ndata: message 2\r\n\r\n"
        b"id: 3\r\ndata: message 3\r\n\r\n"
        b"id: 4\r\ndata: message 4\r\n\r\n"
        b"id: 5\r\ndata: message 5\r\n\r\n"
    )
    assert messages[-1] == {"type": "http.response.body", "body": b"", "more_body": False}


@pytest.mark.anyio
async def test_event_stream_response_resumes_from_numeric_cursor() -> None:
    scope = make_scope([(b"last-event-id", b"3")])
    request = Request(scope)
    cursors: list[int | None] = []

    async def factory(cursor: int | None) -> AsyncGenerator[ServerSentEvent, None]:
        cursors.append(cursor)
        # The replay source re-reads the event at the boundary to avoid gaps.
        for event_id in range((cursor or 0), 6):
            yield ServerSentEvent(id=event_id, data=f"message {event_id}")

    messages: list[Message] = []

    async def send(message: Message) -> None:
        messages.append(message)

    response = EventStreamResponse(request, factory)
    await response(scope, never_disconnects, send)

    assert cursors == [3]
    bodies = b"".join(message["body"] for message in messages if message["type"] == "http.response.body")
    assert bodies == (b"id: 4\r\ndata: message 4\r\n\r\nid: 5\r\ndata: message 5\r\n\r\n")


@pytest.mark.anyio
async def test_event_stream_response_encodes_multiline_data_and_event_name() -> None:
    scope = make_scope()
    request = Request(scope)

    async def factory(cursor: int | None) -> AsyncGenerator[ServerSentEvent, None]:
        yield ServerSentEvent(id=1, data="line one\r\nline two\nline three", event="update")
        yield ServerSentEvent(id=2, data="single line")

    messages: list[Message] = []

    async def send(message: Message) -> None:
        messages.append(message)

    response = EventStreamResponse(request, factory)
    await response(scope, never_disconnects, send)

    bodies = b"".join(message["body"] for message in messages if message["type"] == "http.response.body")
    assert bodies == (
        b"event: update\r\n"
        b"id: 1\r\n"
        b"data: line one\r\n"
        b"data: line two\r\n"
        b"data: line three\r\n\r\n"
        b"id: 2\r\n"
        b"data: single line\r\n\r\n"
    )


@pytest.mark.anyio
@pytest.mark.parametrize("spec_version", ["2.0", "2.4"])
async def test_event_stream_response_closes_iterator_on_disconnect(spec_version: str) -> None:
    scope = make_scope(spec_version=spec_version)
    request = Request(scope)
    disconnected = anyio.Event()
    closed = anyio.Event()
    delivered_bodies: list[bytes] = []

    async def factory(cursor: int | None) -> AsyncGenerator[ServerSentEvent, None]:
        event_id = 0
        try:
            while True:
                event_id += 1
                yield ServerSentEvent(id=event_id, data=f"message {event_id}")
                # A real replay source waits here for the next record to
                # arrive. It can only be interrupted by cancellation, so no
                # second event is producible after the client disconnects.
                await anyio.sleep_forever()
        finally:
            closed.set()

    async def receive() -> Message:
        await disconnected.wait()
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        if message["type"] == "http.response.body" and message.get("more_body"):
            delivered_bodies.append(message["body"])
            # The client disconnects after the first event is delivered.
            disconnected.set()
            if spec_version >= "2.4":
                raise OSError

    response = EventStreamResponse(request, factory)

    with anyio.move_on_after(1) as cancel_scope:
        if spec_version >= "2.4":
            with pytest.raises(ClientDisconnect):
                await response(scope, receive, send)
        else:
            await response(scope, receive, send)

    assert not cancel_scope.cancel_called, "Streaming should stop on its own."
    assert closed.is_set(), "The event source iterator must be closed on disconnect."
    # Exactly one event reaches the wire; the disconnect cancels the source
    # while it waits for the next record, so nothing further is read or sent.
    assert delivered_bodies == [b"id: 1\r\ndata: message 1\r\n\r\n"]


@pytest.mark.anyio
async def test_event_stream_response_does_not_buffer_replay() -> None:
    scope = make_scope()
    request = Request(scope)
    pulled: list[int] = []

    async def factory(cursor: int | None) -> AsyncGenerator[ServerSentEvent, None]:
        for event_id in range(1, 4):
            pulled.append(event_id)
            yield ServerSentEvent(id=event_id, data=f"message {event_id}")

    sent_before_pull: list[tuple[int, int]] = []
    sent_events = 0

    async def send(message: Message) -> None:
        nonlocal sent_events
        if message["type"] == "http.response.body" and message.get("more_body"):
            sent_events += 1
            # At the moment each event is sent, the source must not have
            # pulled further events ahead of it.
            sent_before_pull.append((sent_events, len(pulled)))

    response = EventStreamResponse(request, factory)
    await response(scope, never_disconnects, send)

    assert sent_before_pull == [(1, 1), (2, 2), (3, 3)]


@pytest.mark.anyio
@pytest.mark.parametrize("last_event_id", ["abc", "-1", "1.5", ""])
async def test_event_stream_response_rejects_invalid_cursor(last_event_id: str) -> None:
    scope = make_scope([(b"last-event-id", last_event_id.encode())])
    request = Request(scope)

    async def factory(cursor: int | None) -> AsyncGenerator[ServerSentEvent, None]:
        raise AssertionError("The event source must not start for an invalid cursor.")  # pragma: no cover

    messages: list[Message] = []

    async def send(message: Message) -> None:
        messages.append(message)

    response = EventStreamResponse(request, factory)
    await response(scope, never_disconnects, send)

    assert messages[0]["type"] == "http.response.start"
    assert messages[0]["status"] == 400
