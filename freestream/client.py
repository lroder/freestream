"""The client that talks to the FreeStream server over its socket (#450).

`FreeStreamTransport` and the consumer loop under it are written against these calls. The pipeline is
not: it holds an `EventStreamTransport` (`freestream.interface.transport`), and moving to another queue means
another transport beside this package rather than a change to this file.

    async for partition, record in client.subscribe("pages.to_read", "page.readers"):
        ...                                         # awaits: nothing is asked for while idle

★ A CONSUMER AWAITS ITS NEXT RECORD (2026-09-24). `next` sends one request and the server answers
it when there is a record, the way `read()` on a socket returns when there are bytes. How the records
arrive is this file's business and the server's: a Kafka client's `subscribe` would sit on its own fetch
loop under the same signature, which is why callers never see which.

★ MANY REQUESTS IN FLIGHT ON ONE CONNECTION, matched by id. A held NEXT can be outstanding for minutes,
and meanwhile the same consumer commits, counts attempts and closes keys — the assembler closes a key
from its assembly task while its consumer waits for the next page. So each request carries an `id`,
the server answers with it as `re`, and one task reads every answer off the socket and hands each to
whoever asked. It has to be one connection: a consumer's membership of its group IS its connection, so
a close sent over a second socket would reach a member that does not exist.

★ A DROPPED CONNECTION IS RECONNECTED AND THE CALL RETRIED ONCE. The server restarting under a deploy
is ordinary and a producer should not see it. Retried ONCE rather than looped: a second failure is the
server being down rather than a connection being stale, and a caller that waits forever on that is a
document nobody is told about.

★ EVERY CONNECTION SAYS WHO IT IS FIRST — a HELLO with its role, a name, its pid and host — and says it
again after a reconnect, because to the server a reconnect is a stranger. That is what `show consumers`
on the admin socket lists. It identifies; it authorizes nothing.
"""
from __future__ import annotations

import asyncio
import contextlib
import itertools
import os
import socket
import uuid
from collections.abc import AsyncIterator, Iterator
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from .interface.transport import EventStreamUnavailableError
from .protocol import PREFIX_BYTES, TAKES_BATCHES, Frame, read_prefix
from .record import STREAM_HEADER_PREFIX, Record
from .registry import (
    PartitionNotHeldError,
    RequestRefusedError,
    TopicConflictError,
    TopicError,
    UnknownTopicError,
)

#: How many produce requests to one channel a client keeps in flight at once. When that many are out, the
#: client holds a produce for its next request to the channel and sends every produce held by then in it.
PRODUCE_REQUESTS_IN_FLIGHT = 4

#: The most produces the client sends in one request.
PRODUCE_BATCH_RECORDS = 500

#: A refusal the server answered with, by the name it gave, raised here as the same exception.
_REFUSALS: dict[str, type[TopicError]] = {
    refusal.__name__: refusal for refusal in (TopicError, UnknownTopicError, TopicConflictError,
                                              RequestRefusedError, PartitionNotHeldError)}


class HandlingEndedError(RuntimeError):
    """A produce made in the name of a record whose handling has already finished.

    Raised rather than written straight to the log: an output belongs to the record its handler was
    handed, and one that arrives after that record was completed has lost the step that made it happen
    once. The case that brought it about is a task started inside a handler, which carries the handler's
    context with it and outlives it.
    """


@dataclass(slots=True)
class Output:
    """One record a handler produced, held until its input is completed."""

    channel: str
    value: bytes
    key: str | None = None
    headers: dict[str, str] = field(default_factory=dict)


@dataclass(slots=True)
class _QueuedProduce:
    """A produce the client holds until it sends a request, with the caller that awaits its placement."""

    key: str | None
    headers: dict[str, str]
    value: bytes
    sequence: int
    answered: asyncio.Future[tuple[int, int]]


#: One handled record for `FreeStreamClient.complete_many`: its partition, where its group resumes, and
#: what its handler produced.
Step = tuple[int, int, list["Output"]]


@dataclass(slots=True)
class Handling:
    """The outputs of one record's handler, collected while it runs. See `FreeStreamClient.handling`."""

    client: FreeStreamClient
    outputs: list[Output] = field(default_factory=list)
    ended: bool = False


#: The handling in progress in this context, if any. A context variable so that every produce made while
#: a handler runs, however deep in the call stack, joins its record's COMPLETE without being told to.
_HANDLING: ContextVar[Handling | None] = ContextVar("event_stream_handling", default=None)


class _Connection:
    """One open socket, and the requests waiting on an answer from it."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader, self.writer = reader, writer
        #: request id -> the future its answer resolves.
        self.waiting: dict[int, asyncio.Future[Frame]] = {}
        #: One writer at a time, so two requests' frames never interleave on the socket.
        self.writing = asyncio.Lock()
        self.answers: asyncio.Task[None] | None = None

    @property
    def alive(self) -> bool:
        return not self.writer.is_closing() and self.answers is not None and not self.answers.done()

    async def read_answers(self) -> None:
        """Hand each answer to the request it names, until the socket closes."""
        try:
            while True:
                prefix = await self.reader.readexactly(PREFIX_BYTES)
                header_len, body_len = read_prefix(prefix)
                answer = Frame.decoded(prefix, await self.reader.readexactly(header_len + body_len))
                request_id = answer.header.get("re")
                waiting = self.waiting.pop(request_id, None) if isinstance(request_id, int) else None
                # No one waiting is a NEXT that was canceled while the server held it. Its record
                # was not committed, so the next NEXT is handed it again; dropping it loses nothing.
                if waiting is not None and not waiting.done():
                    waiting.set_result(answer)
        except (OSError, asyncio.IncompleteReadError) as closed:
            self.fail_everything(closed)

    def fail_everything(self, cause: BaseException) -> None:
        for waiting in self.waiting.values():
            if not waiting.done():
                waiting.set_exception(ConnectionResetError(f"the server connection closed: {cause}"))
        self.waiting.clear()


class FreeStreamClient:
    """One connection to the server, opened on first use and re-opened when it drops."""

    def __init__(self, socket_path: str | Path, *, role: str = "client", name: str = "") -> None:
        self._socket_path = str(socket_path)
        self._hello = {"op": "hello", "role": role, "name": name, "pid": os.getpid(),
                       "host": socket.gethostname()}
        #: The number the server gave this connection — what `set consumer <id>` takes.
        self.connection_id: int | None = None
        #: Whether the server said in its HELLO answer that it takes batches; read again on each reconnect.
        self._server_takes_batches = False
        self._connection: _Connection | None = None
        self._connecting = asyncio.Lock()
        self._ids = itertools.count(1)
        #: Set by `close`. A NEXT still held when the client closes fails, and without this its retry
        #: would open a fresh connection for a consumer that is shutting down.
        self._closed = False
        #: Who this client is to the server as a producer, for as long as the object lives — across
        #: reconnects, which is where a resend comes from. See `Topic.produce_once`.
        self._producer_id = uuid.uuid4().hex
        self._sequences = itertools.count()
        #: channel -> produces waiting for a request, and how many requests to it are out now.
        self._produce_queues: dict[str, list[_QueuedProduce]] = {}
        self._produces_in_flight: dict[str, int] = {}
        self._producing: set[asyncio.Task[None]] = set()

    async def hello(self) -> None:
        """Connect now and say who this client is, rather than at the first call. Raises if nobody answers."""
        try:
            await self._connected()
        except (OSError, asyncio.IncompleteReadError) as unreachable:
            raise EventStreamUnavailableError(
                f"the event stream server at {self._socket_path} did not answer") from unreachable

    async def produce(self, channel: str, *, value: bytes, key: str | None = None,
                      headers: dict[str, str] | None = None) -> tuple[int, int] | None:
        """Append one record. Returns the (partition, offset) it was given.

        The topic must have been defined; the server refuses one it does not know (`UnknownTopicError`).

        ★ INSIDE A HANDLER IT IS HELD, NOT SENT, and returns None. The consumer sends everything its
        handler produced together with the commit of the record it handled, as one COMPLETE, so a
        handler that dies partway leaves nothing in the log, and the retry's outputs are the only ones.
        There is no placement to return until then. The caller writes the same call either way.
        """
        handling = _HANDLING.get()
        if handling is not None and handling.client is self:
            if handling.ended:
                raise HandlingEndedError(
                    f"a record for {channel} was produced after the record it belongs to was completed")
            handling.outputs.append(Output(channel, value, key, dict(headers or {})))
            return None
        queued = _QueuedProduce(key, dict(headers or {}), value, next(self._sequences),
                                asyncio.get_running_loop().create_future())
        self._produce_queues.setdefault(channel, []).append(queued)
        self._send_produces(channel)
        return await queued.answered

    def _send_produces(self, channel: str) -> None:
        """Send what waits for `channel`, as long as fewer than PRODUCE_REQUESTS_IN_FLIGHT requests are out.

        ★ THE CLIENT SENDS PRODUCES MADE AT ONCE TOGETHER (2026-12-08). The server spends most of a produce's
        CPU on the request itself and little on the record. An API process that admitted many submissions
        at once therefore cost the server a request for each of them. The client sends a produce at once
        while few requests to its channel are out, so a lone produce goes out immediately. Beyond that, the
        client holds the produces made in the meantime for its next request, in which it sends all of
        them, as a Kafka producer fills a batch while its earlier batches are in flight.
        """
        queue = self._produce_queues.get(channel)
        while queue and self._produces_in_flight.get(channel, 0) < PRODUCE_REQUESTS_IN_FLIGHT:
            batch = queue[:PRODUCE_BATCH_RECORDS]
            del queue[:PRODUCE_BATCH_RECORDS]
            self._produces_in_flight[channel] = self._produces_in_flight.get(channel, 0) + 1
            task = asyncio.get_running_loop().create_task(self._produce_batch(channel, batch))
            self._producing.add(task)
            task.add_done_callback(self._producing.discard)

    async def _produce_batch(self, channel: str, batch: list[_QueuedProduce]) -> None:
        # The same header goes out on the one resend `_call` makes after a drop, sequences and all, so a
        # server that wrote the first attempt answers the second with the same placements.
        try:
            if len(batch) == 1 or not await self._takes_batches():
                # ★ A SERVER FROM BEFORE BATCHES WOULD READ A BATCHED PRODUCE AS ONE RECORD holding every
                # body, so the client sends such a server each produce as a request of its own.
                await asyncio.gather(*(self._produce_one(channel, queued) for queued in batch))
                return
            answer = await self._call(
                {"op": "produce", "channel": channel, "producer": self._producer_id,
                 "records": [{"key": queued.key, "headers": queued.headers, "sequence": queued.sequence,
                              "length": len(queued.value)} for queued in batch]},
                body=b"".join(queued.value for queued in batch))
            for queued, result in zip(batch, answer.header["results"], strict=True):
                if "error" in result:
                    _settle(queued.answered, _refusal(result))
                else:
                    _settle(queued.answered, (result["partition"], result["offset"]))
        except Exception as failure:  # noqa: BLE001 — handed to each caller waiting on the batch
            for queued in batch:
                _settle(queued.answered, failure)
        finally:
            self._produces_in_flight[channel] -= 1
            self._send_produces(channel)

    async def next(self, channel: str, group: str, *,
                   wait: bool = True) -> tuple[int, Record] | None:
        """This consumer's next record, as (partition, record) — awaited until there is one.

        The record is the first one the GROUP has not committed in the partitions this consumer holds,
        so a record whose handler failed comes back as the next one. `wait=False` answers at once, and
        answers None when there is nothing. A topic that is defined but has no producer is ordinary: the
        NEXT is simply held until one arrives.
        """
        taken = await self._next(channel, group, wait=wait, count_start=False)
        return None if taken is None else (taken[0], taken[1])

    async def take(self, channel: str, group: str, *, wait: bool = True) -> tuple[int, Record, int] | None:
        """This consumer's next record with its start counted, as (partition, record, starts so far).

        The count of starts includes this one.
        The server counts the start as it hands the record over, in the same round trip. A server from
        before 2026-12-08, or one whose count did not land because the partition changed hands, answers
        without a count. This client then counts the start with an ATTEMPT of its own.
        """
        taken = await self._next(channel, group, wait=wait, count_start=True)
        if taken is None:
            return None
        partition, record, attempts = taken
        if attempts is None:
            attempts = await self.attempt(channel, group, partition, record.offset)
        return partition, record, attempts

    async def _produce_one(self, channel: str, queued: _QueuedProduce) -> None:
        try:
            answer = await self._call(
                {"op": "produce", "channel": channel, "key": queued.key, "headers": queued.headers,
                 "producer": self._producer_id, "sequence": queued.sequence}, body=queued.value)
        except Exception as failure:  # noqa: BLE001 — handed to the caller waiting on this produce
            _settle(queued.answered, failure)
            return
        _settle(queued.answered, (answer.header["partition"], answer.header["offset"]))

    async def _takes_batches(self) -> bool:
        """Whether the server this client is connected to takes batches, connecting first if need be.

        A client that cannot connect answers no, and the request it sends next reports the failure.
        """
        try:
            await self._connected()
        except (OSError, asyncio.IncompleteReadError):
            return False
        return self._server_takes_batches

    async def take_many(self, channel: str, group: str, max_records: int, *,
                        wait: bool = True) -> list[tuple[int, Record, int]]:
        """Up to `max_records` of this consumer's next records, each with its start counted, in one request.

        Each comes as (partition, record, starts so far). The server answers as soon as it has one record,
        with as many as it can hand at once, so a batch is never held back to fill it. It hands a record
        that a member started before on its own (`ConsumerGroup._cut_the_batch`).
        A consumer commits them by passing them to `complete_many` in the order given. With `wait=False`
        and nothing waiting, the answer is empty.
        """
        if not await self._takes_batches():
            taken_one = await self.take(channel, group, wait=wait)
            return [] if taken_one is None else [taken_one]
        answer = await self._call({"op": "next", "channel": channel, "group": group, "wait": wait,
                                   "count_start": True, "max_records": max_records})
        if answer.header.get("empty"):
            return []
        taken: list[tuple[int, Record, int]] = []
        at = 0
        for described in answer.header["records"]:
            record = _as_handed(answer.body[at:at + described["length"]])
            at += described["length"]
            attempts = described.get("attempt")
            if attempts is None:
                attempts = await self.attempt(channel, group, described["partition"], record.offset)
            taken.append((described["partition"], record, attempts))
        return taken

    async def _next(self, channel: str, group: str, *, wait: bool,
                    count_start: bool) -> tuple[int, Record, int | None] | None:
        request: dict[str, Any] = {"op": "next", "channel": channel, "group": group, "wait": wait}
        if count_start:
            request["count_start"] = True
        answer = await self._call(request)
        if answer.header.get("empty"):
            return None
        attempts: int | None = answer.header.get("attempt")
        return answer.header["partition"], _as_handed(answer.body), attempts

    async def subscribe(self, channel: str, group: str) -> AsyncIterator[tuple[int, Record]]:
        """Every record this consumer is given, for as long as it keeps asking. Idle costs nothing.

        Ask for the next one only after the last is committed or given up on — the server hands over
        the first uncommitted record, so asking sooner is asking for the same one again.
        """
        while True:
            taken = await self.next(channel, group)
            if taken is not None:
                yield taken

    async def attempt(self, channel: str, group: str, partition: int, offset: int) -> int:
        """Tell the server a record is about to run, and learn how many times that makes it."""
        # One token per START: a request resent after a lost answer carries the same one, and the
        # server counts it once (`ConsumerGroup.attempt`).
        answer = await self._call({"op": "attempt", "channel": channel, "group": group,
                                   "partition": partition, "offset": offset, "token": uuid.uuid4().hex})
        attempts: int = answer.header["attempt"]
        return attempts

    async def commit(self, channel: str, group: str, partition: int, next_offset: int) -> None:
        """Record where to resume. `next_offset` is the NEXT record to read, not the last one read."""
        await self._call({"op": "commit", "channel": channel, "group": group,
                          "partition": partition, "next_offset": next_offset})

    @contextlib.contextmanager
    def handling(self) -> Iterator[Handling]:
        """Collect what this client produces while one record is handled; `Consumer.handle` calls it.

        On leaving, the handling is marked ended: a task the handler started keeps a reference to it
        through its context, and a produce from that task raises instead of being lost.
        """
        handling = Handling(self)
        token = _HANDLING.set(handling)
        try:
            yield handling
        finally:
            handling.ended = True
            _HANDLING.reset(token)

    async def complete(self, channel: str, group: str, partition: int, next_offset: int,
                       outputs: list[Output]) -> list[list[int]]:
        """Append a handler's outputs and commit its record, as one step on the server or not at all.

        Returns each output's (partition, offset).
        """
        answer = await self._call(
            {"op": "complete", "channel": channel, "group": group, "partition": partition,
             "next_offset": next_offset,
             "outputs": [{"channel": output.channel, "key": output.key, "headers": output.headers,
                          "length": len(output.value)} for output in outputs]},
            body=b"".join(output.value for output in outputs))
        placements: list[list[int]] = answer.header.get("placements") or []
        return placements

    async def complete_many(self, channel: str, group: str,
                            steps: list[Step]) -> list[list[list[int]] | TopicError]:
        """Complete several handled records in one request, each with its outputs, as `complete` does.

        The caller lists the steps on one partition in the order their records were handed. For each step
        the server answers with its outputs' placements, or with the refusal it gave that step. The server
        completes all the steps on one strand's partitions or refuses them all, so when it refuses, it
        answers every one of those steps with the refusal.
        """
        if not await self._takes_batches():
            return [await self._complete_one(channel, group, step) for step in steps]
        answer = await self._call(
            {"op": "complete", "channel": channel, "group": group,
             "steps": [{"partition": partition, "next_offset": next_offset,
                        "outputs": [{"channel": output.channel, "key": output.key, "headers": output.headers,
                                     "length": len(output.value)} for output in outputs]}
                       for partition, next_offset, outputs in steps]},
            body=b"".join(output.value for _partition, _next_offset, outputs in steps for output in outputs))
        return [_refusal(result) if "error" in result else result["placements"]
                for result in answer.header["results"]]

    async def _complete_one(self, channel: str, group: str, step: Step) -> list[list[int]] | TopicError:
        partition, next_offset, outputs = step
        try:
            return await self.complete(channel, group, partition, next_offset, outputs)
        except TopicError as refused:
            return refused

    async def close_key(self, channel: str, group: str, key: str) -> None:
        """Tell the server this consumer has finished with a key — on a keyed channel, a document done.

        A DRAINING member is handed records only for the keys it has open, and lets its partitions go
        when the last of them is closed; this is how it says one is.
        """
        await self._call({"op": "close", "channel": channel, "group": group, "key": key})

    async def members(self, channel: str, group: str) -> int:
        """How many READY members a group has right now. Zero means nobody would read what is sent."""
        answer = await self._call({"op": "members", "channel": channel, "group": group})
        ready: int = answer.header["ready"]
        return ready

    async def close(self) -> None:
        self._closed = True
        async with self._connecting:
            await self._drop()

    # ------------------------------------------------------------------ inner

    async def _call(self, header: dict[str, Any], *, body: bytes = b"") -> Frame:
        answer = await self._call_once_more_on_a_drop(header, body)
        if "error" in answer.header:
            raise _refusal(answer.header)
        return answer

    async def _call_once_more_on_a_drop(self, header: dict[str, Any], body: bytes) -> Frame:
        try:
            return await self._request(await self._connected(), header, body)
        except (OSError, asyncio.IncompleteReadError):
            async with self._connecting:
                await self._drop()          # stale connection — the server restarted, most likely
        try:
            return await self._request(await self._connected(), header, body)
        except (OSError, asyncio.IncompleteReadError) as unreachable:
            async with self._connecting:
                await self._drop()
            raise EventStreamUnavailableError(
                f"the event stream server at {self._socket_path} did not answer") from unreachable

    async def _request(self, connection: _Connection, header: dict[str, Any], body: bytes) -> Frame:
        request_id = next(self._ids)
        answered: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
        connection.waiting[request_id] = answered
        try:
            async with connection.writing:
                connection.writer.write(Frame(header={**header, "id": request_id}, body=body).encoded())
                await connection.writer.drain()
            return await answered
        finally:
            connection.waiting.pop(request_id, None)

    async def _connected(self) -> _Connection:
        async with self._connecting:
            if self._closed:
                raise EventStreamUnavailableError("this server client has been closed")
            if self._connection is None or not self._connection.alive:
                await self._drop()
                reader, writer = await asyncio.open_unix_connection(self._socket_path)
                connection = _Connection(reader, writer)
                connection.answers = asyncio.create_task(connection.read_answers())
                self._connection = connection
                answer = await self._request(connection, self._hello, b"")
                self.connection_id = answer.header["connection"]
                self._server_takes_batches = bool(answer.header.get(TAKES_BATCHES))
            return self._connection

    async def _drop(self) -> None:
        connection, self._connection = self._connection, None
        if connection is None:
            return
        if connection.answers is not None:
            connection.answers.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await connection.answers
        connection.fail_everything(ConnectionResetError("closed by this client"))
        if not connection.writer.is_closing():
            connection.writer.close()
            # Already gone is exactly what we were trying to achieve.
            with contextlib.suppress(OSError, asyncio.IncompleteReadError):
                await connection.writer.wait_closed()


def _refusal(answered: dict[str, Any]) -> TopicError:
    """The exception for a refusal the server answered with, by the name it gave."""
    return _REFUSALS.get(answered.get("kind", ""), TopicError)(answered["error"])


def _as_handed(framed: bytes) -> Record:
    """A record as the server framed it, without the stream's own headers.

    Those headers (`Topic.produce_once`) are how the server recognizes a resend. They say nothing about
    the record, so a handler never sees them.
    """
    record, _end = Record.unframed(framed)
    own = [name for name in record.headers if name.startswith(STREAM_HEADER_PREFIX)]
    if own:
        record = replace(record, headers={name: value for name, value in record.headers.items()
                                          if name not in own})
    return record


def _settle(answered: asyncio.Future[tuple[int, int]], outcome: tuple[int, int] | BaseException) -> None:
    """Give a waiting produce its placement or its failure, unless its caller stopped waiting."""
    if answered.done():
        return
    if isinstance(outcome, BaseException):
        answered.set_exception(outcome)
    else:
        answered.set_result(outcome)
