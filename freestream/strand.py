"""A strand: one thread, its own event loop, and the partitions it owns outright (#450).

The event processing system must be fully multithreaded (2026-09-25). The server was one asyncio
loop, so it used one core under any load, and the free-threaded interpreter it runs on went unused. It is
now a set of strands, each a thread with its own loop, the design Redpanda runs on Seastar:

  · every partition of every topic belongs to exactly one strand (`EventStreamServer.strand_for`), and
    that strand alone touches its log and each group's state for it: position, acked set, attempt
    counts, the file lock that says which consumer holds it, and the consumers waiting on it;
  · every client connection is homed on one strand, which reads its requests and writes its answers;
  · a strand reaches another only by message — it runs a function on the other strand's loop and awaits
    the result (`ask`), or hands it one to run (`tell`). No lock is shared between strands. The one
    exception is `oldest_unread`, below, which other strands read and only its own strand writes.

So inside a strand nothing interleaves, exactly as inside the one loop it replaced, and the consumer-group
logic that was correct because of that runs unchanged over each strand's partitions: one ConsumerGroup
per consumer per strand, a sub-member, holding only that strand's partitions.

★ ONE RECORD PER NEXT, BY MESSAGE AND NOT BY LOCK (2026-09-26). A consumer waiting for a record
waits on every strand at once, and two strands can find a record for it at the same moment. Each offers
its record to the consumer's home strand; the home accepts the first, while the NEXT is still held, and
declines the rest. A declined record stays where it was: handed to that strand's sub-member, uncommitted,
in a partition the consumer now holds, so the consumer's next NEXT asks that strand first and receives it.

★ EACH STRAND PUBLISHES WHEN ITS OLDEST UNREAD RECORD WAS WRITTEN, PER GROUP (2026-12-08). A NEXT on a
competing channel goes first to the strand holding the oldest waiting record. It used to ask every strand on
every NEXT, and each strand opened a segment file per partition to read one header; on a 32-partition channel
that was 32 file opens and three handoffs between threads for each record, about 0.3 ms of CPU on the dev box.
Each strand now keeps the answer current in `oldest_unread`: it works it out again when a record in one of its
partitions becomes readable and when a group commits there, from stamps and positions held in memory. The home
strand reads the other strands' dictionaries without a message. When it reads a value a moment late, it asks
the strands in a different order. It still delivers the record, since it still polls every strand.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import functools
import inspect
import logging
import shutil
import sys
import threading
import time
from collections.abc import Callable, Coroutine, Iterable
from dataclasses import dataclass, field, replace
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .consumer_group import (
    ConsumerGroup,
    GroupPositions,
    MemberState,
    PartitionState,
    committed_by_every_group,
    oldest_waiting_ns,
)
from .durability import Durability
from .journal import JournalEntry, JournalOutput
from .protocol import MAX_BATCH_RECORDS, PREFIX_BYTES, TAKES_BATCHES, Frame, ProtocolError, read_prefix
from .record import Record
from .registry import PartitionNotHeldError, RequestRefusedError, TopicError, is_valid_name
from .topic import Topic, partition_for

if TYPE_CHECKING:
    from .server import EventStreamServer
    from .state_log import StateLog

log = logging.getLogger(__name__)

#: (connection, channel, group): one consumer's membership of one group.
Member = tuple[int, str, str]
#: One handled record in a COMPLETE: its partition, the offset its group resumes from, and its outputs.
CompleteStep = tuple[int, int, tuple[JournalOutput, ...]]
#: One record for `append_many`: its channel, partition, the record, and its producer id and sequence.
Append = tuple[str, int, Record, str | None, int | None]

#: The least time between two retention checks of one partition. See `Strand._retain`.
RETENTION_CHECK_SECONDS = 1.0

#: How long a dead letter is kept. Nobody consumes a dead-letter topic as a pipeline stage — a person
#: reads it, and replays what they choose — so no group's commits ever let it shrink, and retention for it
#: goes by age instead (2026-09-25: thirty days).
DEAD_LETTER_RETENTION_SECONDS = 30 * 24 * 3600

#: How often each strand looks for dead letters past that age.
DEAD_LETTER_SWEEP_SECONDS = 3600

#: How long a client may leave unread what it was sent before the server drops it. A held NEXT's answer is
#: written without waiting on the socket (`_send`), so a client that stops reading keeps a whole record in
#: this process's memory; dropped, it frees that and its uncommitted record goes to another member.
OUTBOUND_STALL_SECONDS = 30

#: How often each strand looks for those clients.
OUTBOUND_CHECK_SECONDS = 5

#: How long a client may take to send the rest of a frame once its prefix has arrived. The wait for a
#: prefix has no limit, because a consumer between records is idle by design; the rest does, because a
#: client that announces a body and stalls holds a connection and a partly read buffer for good.
FRAME_BODY_SECONDS = 30

#: What `_next` reads from a strand that has not yet published a group's oldest unread record. No record's
#: stamp is negative, so the value cannot be mistaken for one.
_NOT_PUBLISHED = -1

#: How long a strand waits before applying a journal entry again whose outputs did not land, and the
#: longest it waits between attempts after that.
FINISH_FIRST_WAIT_SECONDS = 1.0
FINISH_LONGEST_WAIT_SECONDS = 30.0

#: How long `Strand.stop` waits for the thread to finish before giving up on it.
STOP_SECONDS = 10


class _Offered(Enum):
    """What asking one waiting sub-member came to (`Strand._answer_if_it_can_be`)."""

    OFFERED = "offered"
    RELEASED = "released"
    NOTHING = "nothing"


@dataclass
class Connection:
    """Who is on the other end of one connection, as they said and as the server saw them.

    `role`, `name`, `pid` and `host` come from the client's HELLO; the rest the server keeps. A client
    that never says hello is still a connection — shown as `unknown` — because identity is for the
    people reading the admin socket, not a gate on what a connection may do.
    """

    connection_id: int
    connected_at: float = field(default_factory=time.time)
    last_seen: float = field(default_factory=time.time)
    requests: int = 0
    role: str = "unknown"
    name: str = ""
    pid: int | None = None
    host: str = ""
    state: str = MemberState.READY


class Strand:
    """One thread and its event loop: a share of every topic's partitions, and the connections homed here."""

    def __init__(self, number: int, server: EventStreamServer, state_log: StateLog,
                 seeds: Iterable[tuple[Path, int, PartitionState]] = ()) -> None:
        self.number = number
        self._server = server
        self.loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run, name=f"eventstream-strand-{number}",
                                        daemon=True)
        self._periodic: list[asyncio.Task[None]] = []
        #: This strand's flush barrier: what it writes is on the disk before it answers (`durability.py`).
        self.durability = Durability(self.loop)
        # ---- what this strand owns: its partitions, and everything about them
        #: The topics opened over this strand's partitions, by name.
        self._topics: dict[str, Topic] = {}
        #: Each consumer's sub-member here: its ConsumerGroup over this strand's partitions only.
        self._memberships: dict[Member, ConsumerGroup] = {}
        #: Sub-members waiting for a record from this strand, on behalf of a held NEXT at their home.
        self._waiting: set[Member] = set()
        #: Where this strand appends every change to its groups' state, so it survives a restart
        #: (`state_log.py`). It compacts the log once the log rolls a segment.
        self.state_log = state_log
        state_log.when_full = self._compact_soon
        #: Each group's place in each of this strand's partitions, as the server found it on starting and as
        #: every commit since has left it.
        self._positions = GroupPositions(state_log)
        for home, partition, state in seeds:
            self._positions.seed(home, partition, state)
        #: The COMPLETEs whose outputs have not all landed yet, by entry id, for the next compaction.
        self._unfinished: dict[str, JournalEntry] = {}
        self._compacting = False
        #: (channel, group) -> when the oldest record the group has not read in this strand's partitions was
        #: written, or None when it has read them all; only for a group some NEXT has asked about here.
        #: Only this strand's loop writes it, and every strand's `_next` reads it without a message. A
        #: dictionary's get and set are each atomic on the free-threaded interpreter. Each value is an
        #: integer or None, which the strand replaces whole.
        self.oldest_unread: dict[tuple[str, str], int | None] = {}
        #: (channel, group) -> the group's directory, made once, since a NEXT and a commit both need it.
        self._group_homes: dict[tuple[str, str], Path] = {}
        #: channel -> the groups `oldest_unread` holds a value for. When a record lands, the strand looks only
        #: at its own channel's groups, however many channels the server carries.
        self._published_groups: dict[str, set[str]] = {}
        #: (channel, partition) -> when retention last looked at it.
        self._retained_at: dict[tuple[str, int], float] = {}
        #: retry channel -> when its waiters are next woken, and the timer that will wake them: the earliest
        #: time a record waiting out its delay falls due (`_wake_when_due`).
        self._wakes: dict[str, tuple[int, asyncio.TimerHandle]] = {}
        # ---- the connections homed here
        self._connections: dict[int, Connection] = {}
        self._writers: dict[int, asyncio.StreamWriter] = {}
        #: Members whose consumer has made a NEXT, homed here.
        self._members: set[Member] = set()
        #: member -> the id of its NEXT, while it is held.
        self._pending: dict[Member, Any] = {}
        #: Members whose held NEXT asked the server to count the start of the record it is handed.
        self._counting_starts: set[Member] = set()
        #: member -> how many records the member asked for in its held NEXT, or None when it asked for one
        #: record and expects the older form of answer.
        self._batch_limits: dict[Member, int | None] = {}
        #: member -> how many records a waiting sub-member's NEXT may be handed when a record arrives here.
        self._waiting_limits: dict[Member, int] = {}
        #: member -> the strands where it holds a partition, asked first by its next NEXT.
        self._holding: dict[Member, set[int]] = {}
        #: connection -> when an answer written to it without waiting first left bytes unsent.
        self._unsent_since: dict[int, float] = {}
        #: Spreads a keyless record with no producer sequence; only a direct write has neither.
        self._spread = 0
        #: Answers waiting for a flush before they are sent (`_keep_answering`).
        self._answering: set[asyncio.Task[None]] = set()
        #: Journal entries still being finished: removed after their commit is flushed, or applied again
        #: after their outputs failed to land (`_finish_entry`).
        self._finishing: set[asyncio.Task[None]] = set()

    # ================================================================== running

    def start(self) -> None:
        self._thread.start()
        self.submit(self._start_periodic).result(timeout=STOP_SECONDS)

    def _run(self) -> None:
        asyncio.set_event_loop(self.loop)
        self.durability.install()
        self.loop.run_forever()
        self.loop.close()

    def _start_periodic(self) -> None:
        self._periodic = [self.loop.create_task(self._sweep_dead_letters_periodically()),
                          self.loop.create_task(self._drop_stalled_readers_periodically())]

    def stop(self) -> None:
        """Close this strand's connections, stop its loop, and wait for the thread to end."""
        if not self._thread.is_alive():
            return
        with contextlib.suppress(concurrent.futures.TimeoutError, RuntimeError):
            asyncio.run_coroutine_threadsafe(self._shut_down(), self.loop).result(STOP_SECONDS)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self._thread.join(STOP_SECONDS)

    async def _shut_down(self) -> None:
        # ★ THE SERVER CLOSES ITS CLIENTS' SOCKETS ITSELF. A connected reader never ends its own
        # connection: it sits in a read waiting for the next answer. A client whose socket closes
        # reconnects, which is what it does after any server restart.
        for task in self._periodic:
            task.cancel()
        for _due_ns, wake in self._wakes.values():
            wake.cancel()
        # A clean shutdown gives every partition back, as a crash does through the kernel, so a server
        # started again in the same process (a test, or a tool) can take them.
        for membership in self._memberships.values():
            membership.release()
        for writer in list(self._writers.values()):
            writer.close()
        pending = [task for task in asyncio.all_tasks(self.loop) if task is not asyncio.current_task()]
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)

    # ================================================================== between strands

    def submit(self, function: Callable[..., Any], *args: Any) -> concurrent.futures.Future[Any]:
        """Run `function` on this strand's loop, from any thread; a coroutine function is awaited there."""
        if inspect.iscoroutinefunction(function):
            return asyncio.run_coroutine_threadsafe(function(*args), self.loop)
        future: concurrent.futures.Future[Any] = concurrent.futures.Future()

        def run() -> None:
            try:
                future.set_result(function(*args))
            except BaseException as failure:  # noqa: BLE001 — handed to whoever awaits the future
                future.set_exception(failure)

        self.loop.call_soon_threadsafe(run)
        return future

    async def ask(self, other: Strand, function: Callable[..., Any], *args: Any) -> Any:
        """Run `function` on `other` and await its answer; on this strand itself, call it directly."""
        if other is self:
            answer = function(*args)
            return await answer if inspect.isawaitable(answer) else answer
        return await asyncio.wrap_future(other.submit(function, *args))

    def tell(self, other: Strand, function: Callable[..., Any], *args: Any) -> None:
        """Hand `other` a function to run on its loop, and carry on without waiting for it."""
        other.loop.call_soon_threadsafe(function, *args)

    # ================================================================== the partitions this strand owns

    def _topic(self, name: str) -> Topic:
        """This strand's opening of a defined topic: the partitions of it that this strand owns."""
        if name not in self._topics:
            definition = self._server.registry.get(name)
            self._topics[name] = Topic(
                self._server.root / name, partitions=definition.partitions,
                owned=self._server.partitions_of(self.number, name, definition.partitions),
                seal=self._server.seal)
        return self._topics[name]

    def _membership(self, member: Member, state: str) -> ConsumerGroup:
        """This consumer's sub-member here, made the first time it asks this strand for anything."""
        if member not in self._memberships:
            _connection, channel, group = member
            definition = self._server.registry.get(channel)
            membership = ConsumerGroup(
                self._topic(channel), group, self._server.root / channel,
                keeps_its_partitions=definition.keeps_its_partitions,
                due_by_header=definition.is_retries, positions=self._positions)
            membership.state = state
            self._memberships[member] = membership
        return self._memberships[member]

    def _held_membership(self, member: Member, partition: int) -> ConsumerGroup:
        membership = self._memberships.get(member)
        if membership is None:
            raise PartitionNotHeldError(f"partition {partition} is not held by this consumer")
        return membership

    def append(self, channel: str, partition: int, record: Record, producer: str | None,
               sequence: int | None) -> int:
        """Append one record to a partition this strand owns; it is offered to a consumer once flushed.

        The offset comes back at once, so a connection's produces are written in the order it sent them;
        whoever answers the producer awaits `flushed` first (`_produce`).
        """
        offset = self._write(channel, partition, record, producer, sequence)
        self.durability.when_flushed(functools.partial(self._offer_flushed_record, channel, partition))
        return offset

    def append_many(self, appends: list[Append]) -> tuple[list[int], Exception | None]:
        """Append records to partitions this strand owns, in order, and say each one's offset.

        A batch's records reach the strand in one message. After the flush, the strand offers each partition
        they touch to its waiting consumers once. When an append fails, the strand stops the batch and
        answers with the offsets of the records written before it, as well as the failure.
        """
        offsets: list[int] = []
        failure: Exception | None = None
        touched: dict[tuple[str, int], None] = {}
        try:
            for channel, partition, record, producer, sequence in appends:
                offsets.append(self._write(channel, partition, record, producer, sequence))
                touched[(channel, partition)] = None
        except Exception as failed:  # noqa: BLE001 — handed back with the offsets written before it
            failure = failed
        for channel, partition in touched:
            self.durability.when_flushed(functools.partial(self._offer_flushed_record, channel, partition))
        return offsets, failure

    def _write(self, channel: str, partition: int, record: Record, producer: str | None,
               sequence: int | None) -> int:
        topic = self._topic(channel)
        if producer is not None and sequence is not None:
            return topic.produce_once_to(partition, record, producer, sequence)
        return topic.produce_to(partition, record)

    def _offer_flushed_record(self, channel: str, partition: int) -> None:
        # A new record changes a group's oldest unread one only when the group had nothing waiting here.
        for group in self._published_groups.get(channel, ()):
            if self.oldest_unread.get((channel, group)) is None:
                self._publish_oldest_unread(channel, group)
        self._offer_new_record(channel, partition)
        self._server.notice_a_change()

    async def flushed(self) -> None:
        """Return once everything this strand has written so far is on the disk."""
        await self.durability.barrier()

    def poll_member(self, member: Member, state: str, wait: bool,
                    limit: int = 1) -> tuple[list[tuple[int, Record]], bool]:
        """Up to `limit` records for this consumer from this strand's partitions, and whether it holds any.

        With nothing to hand it and `wait`, the sub-member waits here, in the same step, so a record
        produced a moment later is offered to it rather than missed between the look and the wait.
        """
        membership = self._membership(member, state)
        if member in self._waiting:
            self._waiting.discard(member)
        taken = membership.poll(limit=limit)
        if taken:
            return taken, True
        if wait:
            self._waiting.add(member)
            self._waiting_limits[member] = limit
            self._wake_when_due(member[1], membership)
        return [], bool(membership.owned)

    def oldest_waiting(self, channel: str, group: str) -> int | None:
        """When the oldest record a group has not read in this strand's partitions was written.

        Asked by a home strand the first time it meets the group here; from then on this strand keeps
        the answer current in `oldest_unread`.
        """
        return self._publish_oldest_unread(channel, group)

    def _publish_oldest_unread(self, channel: str, group: str) -> int | None:
        key = (channel, group)
        home = self._group_homes.get(key)
        if home is None:
            home = self._group_homes[key] = self._server.root / channel / "groups" / group
        stamp = oldest_waiting_ns(self._topic(channel), home, self._positions)
        self.oldest_unread[key] = stamp
        self._published_groups.setdefault(channel, set()).add(group)
        return stamp

    def _group_committed(self, channel: str, group: str) -> None:
        if (channel, group) in self.oldest_unread:
            self._publish_oldest_unread(channel, group)

    def let_go(self, member: Member) -> None:
        """A competing consumer took its record elsewhere: hand back whatever it holds here.

        It commits what it was handed before it asks again, so nothing is in hand; a partition it went on
        holding here would only keep another consumer from the next record in it.
        """
        membership = self._memberships.get(member)
        if membership is not None and not membership.keeps_its_partitions:
            membership.release()

    def forget_producer(self, channel: str, partition: int, producer: str) -> None:
        self._topic(channel).forget_producer(partition, producer)

    def drop_waiter(self, member: Member) -> None:
        self._waiting.discard(member)
        self._waiting_limits.pop(member, None)

    async def commit(self, member: Member, partition: int, next_offset: int) -> None:
        """Record where a group resumes, on the disk before the consumer is told."""
        self._held_membership(member, partition).commit(partition, next_offset)
        _connection, channel, group = member
        self._group_committed(channel, group)
        self._retain(channel, partition)
        await self.durability.barrier()

    async def attempt(self, member: Member, partition: int, offset: int, token: str | None) -> int:
        return (await self.attempt_many(member, [(partition, offset, token)]))[0]

    async def attempt_many(self, member: Member, starts: list[tuple[int, int, str | None]]) -> list[int]:
        """Count the starts of a batch of records, as (partition, offset, token), behind one flush."""
        counts = self._held_membership(member, starts[0][0]).attempt_many(starts)
        await self.durability.barrier()
        return counts

    async def complete(self, member: Member, partition: int, next_offset: int,
                       outputs: tuple[JournalOutput, ...]) -> list[list[int]]:
        """Commit one handled record with its handler's outputs; see `complete_steps`."""
        return (await self.complete_steps(member, [(partition, next_offset, outputs)]))[0]

    async def complete_steps(self, member: Member, steps: list[CompleteStep]) -> list[list[list[int]]]:
        """Commit handled records and see every one of their handlers' outputs land, exactly once.

        Each step is (partition, next offset, outputs), and the strand answers with each step's placements.
        The strand plans every step before it writes anything, so when this member may not take one of the
        steps, the strand refuses the whole call. It then appends the steps on each partition to the state
        log as one entry, whose plan is where those steps together leave the group and whose outputs are
        theirs in order. After that it applies the entries (see `journal.py`). The strand applies the
        commits first, here, before any output. Their partitions are this strand's, so no other request
        can come between a plan and its write. A consumer that leaves while the server sends the outputs to
        their own strands therefore cannot have its records handed to another member first. The strand
        that owns an output's partition writes it, by message, under its entry's producer id, so a replay
        never writes one twice.
        """
        _connection, channel, group = member
        by_partition: dict[int, list[int]] = {}
        for index, (partition, _next_offset, _outputs) in enumerate(steps):
            by_partition.setdefault(partition, []).append(index)
        planned = []
        for partition, indices in by_partition.items():
            membership = self._held_membership(member, partition)
            plan = membership.plan_steps(partition, [steps[index][1] for index in indices])
            planned.append((indices, membership, plan))
        entries = [(indices, membership, JournalEntry.new(channel, group, plan, tuple(
                        output for index in indices for output in steps[index][2])))
                   for indices, membership, plan in planned]
        for _indices, _membership, entry in entries:
            self.state_log.write_complete(entry)
            self._unfinished[entry.entry_id] = entry
        await self.durability.barrier()                   # the entries are on the disk before they act
        for _indices, membership, entry in entries:
            membership.apply(entry.plan, logged=True)
            self._retain(channel, entry.plan.partition)
        self._group_committed(channel, group)
        landed = await asyncio.gather(*(self._land(entry) for _indices, _membership, entry in entries))
        placements: list[list[list[int]]] = [[] for _step in steps]
        for (indices, _membership, _entry), entry_placements in zip(entries, landed, strict=True):
            at = 0
            for index in indices:
                count = len(steps[index][2])
                placements[index] = entry_placements[at:at + count]
                at += count
        return placements

    async def _land(self, entry: JournalEntry) -> list[list[int]]:
        """Land one applied entry's outputs and mark it done; its placements, or none if they failed."""
        try:
            placements = await self._server.append_outputs(self, entry)
        except Exception:
            # ★ THE STEP HAPPENED WHEN THE ENTRY WAS APPENDED, so an output that fails to land now
            # is finished, not abandoned. The consumer is told the COMPLETE succeeded — its record is
            # committed and must not come back — and the strand applies the entry again until its outputs
            # land, which is what a restart's replay would do, without waiting for a restart. An output
            # the failed attempt did write is recognized in its partition and not written twice.
            log.exception("%s/%s: a COMPLETE's outputs did not all land; finishing its journal entry",
                          entry.channel, entry.group)
            self._keep_finishing(self._finish_entry(entry))
            return []
        # The outputs are on the disk (`append_outputs` waits for them), and the commit came with the entry,
        # so the entry is done. The strand does not wait for that record to flush. A replay that finds the
        # entry undone lands its outputs again, and the strand recognizes each one in its partition and
        # does not write it twice.
        self._entry_done(entry)
        return placements

    def _compact_soon(self) -> None:
        if not self._compacting:
            self._compacting = True
            self._keep_finishing(self._compact_state_log())

    async def _compact_state_log(self) -> None:
        """Snapshot this strand's group state and unfinished entries, then drop what the snapshot replaced.

        The older segments go only once the snapshot is on the disk (`state_log.py`).
        """
        try:
            start = self.state_log.next_offset
            for home, partition, state in self._positions.every_state():
                self.state_log.write_partition(home, partition, state)
            for entry in list(self._unfinished.values()):
                self.state_log.write_complete(entry)
                if entry.landed:
                    self.state_log.write_landed(entry)
            await self.durability.barrier()
            self.state_log.drop_before(start)
        finally:
            self.state_log.compacted()
            self._compacting = False

    def _keep_finishing(self, work: Coroutine[Any, Any, None]) -> None:
        """Run a journal entry's remaining work as a task the strand holds until it ends."""
        task = self.loop.create_task(work)
        self._finishing.add(task)
        task.add_done_callback(self._finishing.discard)

    def _entry_done(self, entry: JournalEntry) -> None:
        """Record that every output of an entry has landed, and forget it."""
        self.state_log.write_done(entry)
        self._unfinished.pop(entry.entry_id, None)
        self._server.forget_journal_producer(self, entry)

    async def _finish_entry(self, entry: JournalEntry) -> None:
        """Apply a journal entry's outputs again until they land, then remove the entry."""
        wait = FINISH_FIRST_WAIT_SECONDS
        while True:
            await asyncio.sleep(wait)
            try:
                await self._server.append_outputs(self, entry)
            except Exception:
                log.exception("a journal entry's outputs still did not land; trying again in %.0fs", wait)
                wait = min(wait * 2, FINISH_LONGEST_WAIT_SECONDS)
                continue
            self._entry_done(entry)
            log.info("a journal entry's outputs have landed")
            return

    def close_key(self, member: Member, key: bytes) -> None:
        """A consumer has finished with a key: what lets a DRAINING sub-member give its partitions up."""
        membership = self._memberships.get(member)
        if membership is not None:
            membership.close_key(key)
            self._offer(member[1])

    def forget(self, connection: int) -> None:
        """Release every sub-member of a departed connection, so the next consumer can take its partitions."""
        channels = set()
        for member in [held for held in self._memberships if held[0] == connection]:
            self._memberships.pop(member).release()
            self._waiting.discard(member)
            self._waiting_limits.pop(member, None)
            channels.add(member[1])
        for channel in channels:
            self._offer(channel)

    def set_state(self, connection: int, state: str) -> None:
        channels = set()
        for member, membership in self._memberships.items():
            if member[0] == connection:
                membership.state = state
                channels.add(member[1])
        for channel in channels:
            self._offer(channel)

    def has_members(self, channel: str, group: str | None = None) -> bool:
        return any(held_channel == channel and group in (None, held_group)
                   for (_connection, held_channel, held_group) in self._memberships)

    def remove_topic_files(self, name: str, partitions: int) -> None:
        """Delete this strand's partitions of a topic being removed, and every group's files for them.

        The topic is no longer defined by now, so its width comes from the caller.
        """
        self._topics.pop(name, None)
        self.state_log.forget_topic(name)
        for group in self._published_groups.pop(name, set()):
            self.oldest_unread.pop((name, group), None)
            self._group_homes.pop((name, group), None)
        for partition in self._server.partitions_of(self.number, name, partitions):
            shutil.rmtree(self._server.root / name / f"{partition:04d}", ignore_errors=True)
        for group_home in (self._server.root / name / "groups").glob("*"):
            self.remove_group_files(name, group_home.name, partitions)

    def remove_group_files(self, channel: str, group: str, partitions: int) -> None:
        """Delete a retired group's files for this strand's partitions, and forget its positions here."""
        home = self._server.root / channel / "groups" / group
        self.state_log.forget_group(channel, group)
        self._positions.forget(home)
        self.oldest_unread.pop((channel, group), None)
        self._group_homes.pop((channel, group), None)
        self._published_groups.get(channel, set()).discard(group)
        for partition in self._server.partitions_of(self.number, channel, partitions):
            for path in home.glob(f"{partition:04d}.*"):
                path.unlink(missing_ok=True)

    # ---- waking the consumers that wait on this strand

    def _offer(self, channel: str) -> None:
        """Offer every waiting sub-member on a channel whatever it can now be handed.

        For a change in who holds what — a consumer gone, a key closed, a state set. A produce adds one
        record to one partition and uses `_offer_new_record`, which asks only who could take it.

        ★ IN PASSES, UNTIL A PASS CHANGES NOTHING. A member that is draining or in maintenance lets its
        partitions go when it is asked, and a waiter asked earlier in the same pass may be the one that
        could take them.
        """
        changed = True
        while changed:
            changed = False
            for member in [held for held in self._waiting if held[1] == channel]:
                if self._answer_if_it_can_be(member) is not _Offered.NOTHING:
                    changed = True

    def _offer_new_record(self, channel: str, partition: int) -> None:
        """Offer one new record in `partition` to the one waiter per group that can take it.

        ★ ONE RECORD ANSWERS AT MOST ONE WAITER PER GROUP, so only the sub-members that could take it
        are asked: the one that holds the partition, if it is waiting — and if it holds it and is busy,
        it reads the record on its next NEXT and nobody else can have it — or, when nobody holds it, the
        waiters in turn until one takes it (the adversarial review, 2026-09-25, #11). A waiter that lets
        partitions go when asked is a change in who holds what, and the whole-channel pass runs.
        """
        groups = {group for (_connection, held_channel, group) in self._waiting if held_channel == channel}
        for group in groups:
            members = [member for member in self._memberships
                       if member[1] == channel and member[2] == group]
            holder = next((member for member in members
                           if self._memberships[member].holds(partition)), None)
            if holder is not None:
                if holder in self._waiting:
                    self._answer_if_it_can_be(holder)
                continue
            for member in [member for member in members if member in self._waiting]:
                offered = self._answer_if_it_can_be(member)
                if offered is _Offered.RELEASED:
                    self._offer(channel)
                    return
                if offered is _Offered.OFFERED:
                    break

    def _answer_if_it_can_be(self, member: Member) -> _Offered:
        """Poll one waiting sub-member, and offer its home any record the poll handed it."""
        membership = self._memberships[member]
        holding = len(membership.owned)
        taken = membership.poll(limit=self._waiting_limits.get(member, 1))
        if taken:
            self._waiting.discard(member)
            home = self._server.home_of(member[0])
            self.tell(home, home.accept_offer, member, self.number, taken)
            return _Offered.OFFERED
        self._wake_when_due(member[1], membership)
        return _Offered.RELEASED if len(membership.owned) < holding else _Offered.NOTHING

    def _wake_when_due(self, channel: str, membership: ConsumerGroup) -> None:
        """On a retry topic, wake this channel's waiters when the next waiting record falls due.

        Nothing is produced when a delay runs out, so nothing else would offer the record to anybody: a
        timer stands in for the produce. One per channel, at the earliest time any poll here found, and a
        waiter that finds nothing when it fires sets the next one.
        """
        due_ns = membership.next_due_ns
        if due_ns is None:
            return
        scheduled = self._wakes.get(channel)
        if scheduled is not None:
            if scheduled[0] <= due_ns:
                return
            scheduled[1].cancel()
        delay_seconds = max(0.0, (due_ns - time.time_ns()) / 1_000_000_000)
        self._wakes[channel] = (due_ns, self.loop.call_later(delay_seconds, self._wake, channel))

    def _wake(self, channel: str) -> None:
        self._wakes.pop(channel, None)
        self._offer(channel)

    # ---- keeping the partitions small

    def _retain(self, channel: str, partition: int) -> None:
        """Drop whole segments of this partition that every group has read past.

        A commit is the only moment that can make a segment deletable, so it is checked here rather than
        on a timer — and at most once a second per partition, because a reader commits after every page.
        """
        now = time.monotonic()
        if now - self._retained_at.get((channel, partition), 0.0) < RETENTION_CHECK_SECONDS:
            return
        self._retained_at[(channel, partition)] = now
        dropped = self._topic(channel).log(partition).drop_segments_before(
            committed_by_every_group(self._server.root / channel, partition, self._positions))
        if dropped:
            log.info("%s/%04d: %d segment(s) every group had passed, deleted", channel, partition,
                     dropped)

    def sweep_dead_letters(self, now_ns: int | None = None) -> int:
        """Delete this strand's dead-letter segments whose newest record is past the retention."""
        cutoff_ns = (now_ns or time.time_ns()) - DEAD_LETTER_RETENTION_SECONDS * 1_000_000_000
        dropped = 0
        for definition in self._server.registry.all():
            if definition.is_dead_letters:
                topic = self._topic(definition.name)
                for partition in topic.owned_partitions:
                    dropped += topic.log(partition).drop_segments_older_than(cutoff_ns)
        if dropped:
            log.info("%d dead-letter segment(s) past %d days, deleted", dropped,
                     DEAD_LETTER_RETENTION_SECONDS // 86400)
            self._server.notice_a_change()
        return dropped

    async def _sweep_dead_letters_periodically(self) -> None:
        while True:
            self.sweep_dead_letters()
            await asyncio.sleep(DEAD_LETTER_SWEEP_SECONDS)

    # ---- what the consoles read, as plain data

    def snapshot(self) -> dict[str, Any]:
        """Everything the consoles read from this strand, copied out on its own loop."""
        topics: dict[str, dict[int, dict[str, int]]] = {}
        for definition in self._server.registry.all():
            topic = self._topic(definition.name)
            topics[definition.name] = {
                partition: {"next": topic.log(partition).next_offset,
                            "first": topic.log(partition).first_offset,
                            "bytes": topic.log(partition).bytes_held,
                            "segments": topic.log(partition).segment_count}
                for partition in topic.owned_partitions}
        members = [{"connection": member[0], "channel": member[1], "group": member[2],
                    "state": membership.state, "partitions": membership.owned,
                    "open_keys": len(membership.open_keys),
                    "keys": sorted(key.decode(errors="replace") for key in membership.open_keys),
                    "waiting": member in self._waiting}
                   for member, membership in self._memberships.items()]
        return {"topics": topics, "members": members,
                "connections": [replace(seen) for seen in self._connections.values()],
                "homed": sorted(self._members), "pending": sorted(self._pending)}

    def lag(self, channel: str, group: str) -> dict[int, int]:
        """A group's uncommitted records in each of this strand's partitions of `channel`."""
        return ConsumerGroup(self._topic(channel), group, self._server.root / channel,
                             positions=self._positions).lag()

    def dead_letters(self, name: str) -> list[Record]:
        topic = self._topic(name)
        return [record for partition in topic.owned_partitions
                for record in topic.log(partition).read_from(0)]

    # ================================================================== the connections homed here

    def adopt(self, sock: Any, connection: int) -> None:
        """Take a connection the server accepted, and serve it on this strand's loop."""
        self.loop.create_task(self._serve_connection(sock, connection))

    async def _serve_connection(self, sock: Any, connection: int) -> None:
        """One client, until it goes away. A frame it cannot read ends the connection.

        Dropped rather than skipped: a client and a server that disagree about where a frame ends cannot
        resynchronize, and pretending otherwise would hand the next request a body that belongs to the
        last one.
        """
        reader, writer = await asyncio.open_unix_connection(sock=sock)
        self._writers[connection] = writer
        self._connections[connection] = Connection(connection)
        try:
            while True:
                prefix = await reader.readexactly(PREFIX_BYTES)
                header_len, body_len = read_prefix(prefix)
                async with asyncio.timeout(FRAME_BODY_SECONDS):
                    rest = await reader.readexactly(header_len + body_len)
                response = await self._handle(Frame.decoded(prefix, rest), connection)
                if isinstance(response, Coroutine):
                    self._keep_answering(connection, response)
                elif response is not None:
                    writer.write(response.encoded())
                async with asyncio.timeout(OUTBOUND_STALL_SECONDS):
                    await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
            pass                                        # the client left; ordinary
        except ProtocolError:
            log.exception("dropping a connection that sent a frame we cannot read")
        except TimeoutError:
            log.warning("dropping connection %d: it stalled mid-frame, or stopped reading its answers",
                        connection)
        finally:
            self._forget_connection(connection)
            writer.close()
            with contextlib.suppress(ConnectionResetError, BrokenPipeError):
                await writer.wait_closed()

    def _forget_connection(self, connection: int) -> None:
        for member in [held for held in self._members if held[0] == connection]:
            self._members.discard(member)
            self._pending.pop(member, None)
            self._counting_starts.discard(member)
            self._batch_limits.pop(member, None)
            self._holding.pop(member, None)
            self._server.count_member(member, -1)
        self._connections.pop(connection, None)
        self._writers.pop(connection, None)
        self._unsent_since.pop(connection, None)
        for strand in self._server.strands:
            self.tell(strand, strand.forget, connection)
        self._server.notice_a_change()

    async def _handle(self, request: Frame,
                      connection: int) -> Frame | Coroutine[Any, Any, Frame] | None:
        """One request in; its answer, the answer still to come, or None for a NEXT the server holds."""
        seen = self._connections[connection]
        seen.last_seen, seen.requests = time.time(), seen.requests + 1
        try:
            answer = await self._answer(request, connection, seen)
        except TopicError as refused:
            # Answered, not dropped: a topic nobody defined is the caller's mistake to be told about,
            # where a frame the server cannot read leaves nothing to answer.
            answer = Frame(header={"error": str(refused), "kind": type(refused).__name__})
        self._server.notice_a_change()
        if isinstance(answer, Coroutine):
            return self._answered_later(answer, request.header.get("id"))
        if answer is not None:
            answer.header["re"] = request.header.get("id")
        return answer

    @staticmethod
    async def _answered_later(pending: Coroutine[Any, Any, Frame], request_id: Any) -> Frame:
        answer = await pending
        answer.header["re"] = request_id
        return answer

    def _keep_answering(self, connection: int, pending: Coroutine[Any, Any, Frame]) -> None:
        """Send an answer once it is ready, while the connection goes on reading its next requests."""
        async def answer() -> None:
            self._send(connection, await pending)
        task = self.loop.create_task(answer())
        self._answering.add(task)
        task.add_done_callback(self._answering.discard)

    async def _answer(self, request: Frame, connection: int,
                      seen: Connection) -> Frame | Coroutine[Any, Any, Frame] | None:
        operation = request.header.get("op")
        if operation == "produce" and "records" in request.header:
            return await self._produce_many(request)
        if operation == "produce":
            return await self._produce(request)
        if operation == "next":
            return await self._next(request, connection, seen)
        if operation == "complete" and "steps" in request.header:
            return await self._complete_steps(request, connection)
        if operation in ("commit", "attempt", "complete"):
            return await self._to_the_partition(operation, request, connection)
        if operation == "hello":
            seen.role = str(request.header.get("role") or "unknown")
            seen.name = str(request.header.get("name") or "")
            seen.pid = request.header.get("pid")
            seen.host = str(request.header.get("host") or "")
            return Frame(header={"connection": connection, TAKES_BATCHES: True})
        if operation == "close":
            return await self._close(request, connection)
        if operation == "members":
            return await self._count_ready(request)
        raise ProtocolError(f"unknown operation {operation!r}")

    async def _produce(self, request: Frame) -> Coroutine[Any, Any, Frame]:
        """Append one record: checked here, chosen a partition here, written by the strand that owns it.

        What comes back is the answer still to be given, once the record is on the disk: the connection
        reads its next request meanwhile, and the produces it sends in that time share the owner's flush.
        """
        channel = request.header["channel"]
        record = self._server.record_for(channel, request.header.get("key"),
                                         request.header.get("headers") or {}, request.body)
        producer, sequence = request.header.get("producer"), request.header.get("sequence")
        numbered = isinstance(producer, str) and isinstance(sequence, int)
        partitions = self._server.registry.get(channel).partitions
        self._spread += 1
        partition = partition_for(record.key, partitions, spread=self._spread,
                                  producer=producer if numbered else None,
                                  sequence=sequence if numbered else None)
        owner = self._server.strand_for(channel, partition)
        offset = await self.ask(owner, owner.append, channel, partition, record,
                                producer if numbered else None, sequence if numbered else None)

        async def once_flushed() -> Frame:
            await self.ask(owner, owner.flushed)
            return Frame(header={"partition": partition, "offset": offset})
        return once_flushed()

    async def _produce_many(self, request: Frame) -> Coroutine[Any, Any, Frame]:
        """Append a batch of records to one channel, each checked and placed as a produce of its own.

        A record the server refuses is answered with its refusal and the others are written, since a
        client batches whatever produces its callers made at once (`FreeStreamClient.produce`). The
        records go to their owner strands in one message each. The answer goes once all are flushed.
        """
        channel, producer = request.header["channel"], request.header.get("producer")
        partitions = self._server.registry.get(channel).partitions
        results: list[dict[str, Any]] = []
        by_owner: dict[int, list[tuple[int, Append]]] = {}
        at = 0
        for described in request.header["records"]:
            value = request.body[at:at + described["length"]]
            at += described["length"]
            sequence = described.get("sequence")
            numbered = isinstance(producer, str) and isinstance(sequence, int)
            try:
                record = self._server.record_for(channel, described.get("key"),
                                                 described.get("headers") or {}, value)
            except TopicError as refused:
                results.append({"error": str(refused), "kind": type(refused).__name__})
                continue
            self._spread += 1
            partition = partition_for(record.key, partitions, spread=self._spread,
                                      producer=producer if numbered else None,
                                      sequence=sequence if numbered else None)
            results.append({"partition": partition})
            by_owner.setdefault(self._server.strand_for(channel, partition).number, []).append(
                (len(results) - 1, (channel, partition, record, producer if numbered else None,
                                    sequence if numbered else None)))
        owners = [self._server.strands[number] for number in by_owner]
        written = await asyncio.gather(*(self.ask(owner, owner.append_many,
                                                  [append for _index, append in by_owner[owner.number]])
                                         for owner in owners))
        for owner, (offsets, failure) in zip(owners, written, strict=True):
            for position, (index, _append) in enumerate(by_owner[owner.number]):
                if position < len(offsets):
                    results[index]["offset"] = offsets[position]
                else:
                    results[index] = {"error": str(failure), "kind": type(failure).__name__}

        async def once_flushed() -> Frame:
            await asyncio.gather(*(self.ask(owner, owner.flushed) for owner in owners))
            return Frame(header={"results": results})
        return once_flushed()

    async def _next(self, request: Frame, connection: int, seen: Connection) -> Frame | None:
        """This consumer's next record — now if any strand has one, and otherwise when one does.

        The NEXT is held here before any strand is asked, so an offer that arrives while the others are
        still being asked is accepted rather than declined and left behind.
        """
        channel, group = request.header["channel"], request.header["group"]
        # ★ A GROUP NAME BECOMES A DIRECTORY, so it is held to the rule a topic's name is.
        if not is_valid_name(group):
            raise RequestRefusedError(f"{group!r} is not a group name")
        self._server.registry.get(channel)            # refuses a topic nobody defined
        member = (connection, channel, group)
        if member in self._pending:
            raise ProtocolError(f"{channel}/{group}: a second NEXT while the first is still held")
        if member not in self._members:
            self._members.add(member)
            self._server.count_member(member, +1)
        wait = bool(request.header.get("wait", True))
        requested = request.header.get("max_records")
        limit = 1 if requested is None else max(1, min(int(requested), MAX_BATCH_RECORDS))
        self._batch_limits[member] = None if requested is None else limit
        self._pending[member] = request.header.get("id")
        if request.header.get("count_start"):
            self._counting_starts.add(member)
        else:
            self._counting_starts.discard(member)
        holding = self._holding.setdefault(member, set())
        strands = self._server.strands
        competing = not self._server.registry.get(channel).keeps_its_partitions
        if competing:
            # ★ OLDEST FIRST ACROSS THE SERVER, NOT ONLY WITHIN A STRAND. Each strand owns every Nth
            # partition, so a return's pages are spread over all of them; a consumer that went back to the
            # strand it last read from stayed there, a strand with one reader fewer fell behind, and every
            # fourth page of a 286-page return was read late, holding back each form it belonged to
            # (2026-09-28). The strand holding the oldest waiting record is asked first.
            order = await self._strands_oldest_first(channel, group, strands)
        else:
            others = [strand for strand in strands if strand.number not in holding]
            start = connection % len(others) if others else 0
            order = ([strand for strand in strands if strand.number in holding]
                     + others[start:] + others[:start])
        for strand in order:
            if member not in self._pending:
                break                                   # an offer answered it meanwhile
            taken, holds = await self.ask(strand, strand.poll_member, member, seen.state, wait, limit)
            (holding.add if holds else holding.discard)(strand.number)
            if taken and member in self._pending:
                del self._pending[member]
                self._drop_waiters(member, except_strand=strand.number)
                if competing:
                    for other in strands:
                        if other is not strand:
                            self.tell(other, other.let_go, member)
                    holding.intersection_update({strand.number})
                return await self._counted_delivery(member, strand, taken)
        if member not in self._pending:
            return None
        if not wait:
            del self._pending[member]
            return Frame(header={"empty": True})
        return None

    async def _strands_oldest_first(self, channel: str, group: str, strands: list[Strand]) -> list[Strand]:
        """The strands in the order a competing NEXT asks them: the one holding the oldest record first."""
        # Each strand publishes its answer (`oldest_unread`); one that has not met the group yet is asked.
        key = (channel, group)
        waiting = [strand.oldest_unread.get(key, _NOT_PUBLISHED) for strand in strands]
        unpublished = [index for index, stamp in enumerate(waiting) if stamp == _NOT_PUBLISHED]
        if unpublished:
            answers = await asyncio.gather(
                *(self.ask(strands[index], strands[index].oldest_waiting, channel, group)
                  for index in unpublished))
            for index, answer in zip(unpublished, answers, strict=True):
                waiting[index] = answer
        return [strand for _stamp, _number, strand in sorted(
            (stamp if stamp is not None else sys.maxsize, strand.number, strand)
            for stamp, strand in zip(waiting, strands, strict=True))]

    def accept_offer(self, member: Member, strand_number: int, taken: list[tuple[int, Record]]) -> None:
        """A strand found records for a waiting consumer: answer its held NEXT, or decline.

        When another strand or this one has already answered the NEXT, this strand declines the offer. The
        records then stay with the strand that offered them, handed to its sub-member and uncommitted. The
        consumer's next NEXT asks that strand first.
        """
        self._holding.setdefault(member, set()).add(strand_number)
        if member not in self._pending:
            return
        request_id = self._pending.pop(member)
        self._drop_waiters(member, except_strand=strand_number)
        owner = self._server.strands[strand_number]

        async def answer() -> Frame:
            delivery = await self._counted_delivery(member, owner, taken)
            delivery.header["re"] = request_id
            return delivery
        self._keep_answering(member[0], answer())

    async def _counted_delivery(self, member: Member, owner: Strand,
                                taken: list[tuple[int, Record]]) -> Frame:
        """Answer a NEXT. When the consumer asked, the strand that owns each record counts its start first.

        ★ THE SERVER COUNTS A START WHEN IT HANDS THE RECORD OVER (2026-12-08). A consumer used to make a
        separate ATTEMPT request before its handler ran, a round trip per record that cost the server about
        0.36 ms of CPU on the dev box. A consumer that sends `count_start` with its NEXT is told the count in
        the answer, which goes out only once the count is on the disk, so a record that crashes its
        consumer is still counted. When the answer to a NEXT is lost, the server has counted one start for a
        record that no handler started, which can only bring that record's dead letter one start sooner.
        """
        counts: list[int] | None = None
        if member in self._counting_starts:
            try:
                counts = await self.ask(owner, owner.attempt_many, member,
                                        [(partition, record.offset, None) for partition, record in taken])
            except (PartitionNotHeldError, RequestRefusedError):
                # The consumer let the partition go before the count landed. It is handed the records
                # uncounted, and its client counts each start with an ATTEMPT of its own, as before.
                log.info("%s partition %d offset %d: the start was not counted on delivery", member[1],
                         taken[0][0], taken[0][1].offset)
        if self._batch_limits.get(member) is None:
            partition, record = taken[0]
            answer = Frame(header={"partition": partition}, body=record.framed(record.offset))
            if counts is not None:
                answer.header["attempt"] = counts[0]
            return answer
        framed = [record.framed(record.offset) for _partition, record in taken]
        described: list[dict[str, int]] = []
        for index, ((partition, _record), body) in enumerate(zip(taken, framed, strict=True)):
            described.append({"partition": partition, "length": len(body)})
            if counts is not None:
                described[-1]["attempt"] = counts[index]
        return Frame(header={"records": described}, body=b"".join(framed))

    def _drop_waiters(self, member: Member, *, except_strand: int) -> None:
        for strand in self._server.strands:
            if strand.number != except_strand:
                self.tell(strand, strand.drop_waiter, member)

    async def _to_the_partition(self, operation: str, request: Frame, connection: int) -> Frame:
        channel, group, partition = (request.header["channel"], request.header["group"],
                                     request.header["partition"])
        member = (connection, channel, group)
        owner = self._server.strand_for(channel, partition)
        if operation == "commit":
            await self.ask(owner, owner.commit, member, partition, request.header["next_offset"])
            return Frame(header={"committed": True})
        if operation == "attempt":
            count = await self.ask(owner, owner.attempt, member, partition, request.header["offset"],
                                   request.header.get("token"))
            return Frame(header={"attempt": count})
        outputs, _at = self._outputs_of(request.header.get("outputs") or [], request.body, 0)
        placements = await self.ask(owner, owner.complete, member, partition,
                                    request.header["next_offset"], outputs)
        return Frame(header={"completed": True, "placements": placements})

    async def _complete_steps(self, request: Frame, connection: int) -> Frame:
        """A COMPLETE of several handled records: each owner strand completes the steps on its partitions.

        Each owner plans all of its steps before it writes any, so it completes them all or refuses them
        all. Each step's answer is its placements, or the refusal its owner gave.
        """
        channel, group = request.header["channel"], request.header["group"]
        member = (connection, channel, group)
        steps: list[CompleteStep] = []
        at = 0
        for described in request.header["steps"]:
            outputs, at = self._outputs_of(described.get("outputs") or [], request.body, at)
            steps.append((described["partition"], described["next_offset"], outputs))
        by_owner: dict[int, list[int]] = {}
        for index, (partition, _next_offset, _outputs) in enumerate(steps):
            by_owner.setdefault(self._server.strand_for(channel, partition).number, []).append(index)

        async def completed_by(owner: Strand, indices: list[int]) -> list[dict[str, Any]]:
            try:
                placements = await self.ask(owner, owner.complete_steps, member,
                                            [steps[index] for index in indices])
            except TopicError as refused:
                return [{"error": str(refused), "kind": type(refused).__name__} for _index in indices]
            return [{"placements": step_placements} for step_placements in placements]

        answers = await asyncio.gather(*(completed_by(self._server.strands[number], indices)
                                         for number, indices in by_owner.items()))
        results: list[dict[str, Any]] = [{} for _step in steps]
        for indices, owner_results in zip(by_owner.values(), answers, strict=True):
            for index, result in zip(indices, owner_results, strict=True):
                results[index] = result
        return Frame(header={"completed": True, "results": results})

    def _outputs_of(self, described_outputs: list[dict[str, Any]], body: bytes,
                    at: int) -> tuple[tuple[JournalOutput, ...], int]:
        """The outputs a COMPLETE describes, cut from its body from `at`, and where the next ones start."""
        outputs = []
        for described in described_outputs:
            value = body[at:at + described["length"]]
            at += described["length"]
            outputs.append(JournalOutput(described["channel"], self._server.record_for(
                described["channel"], described.get("key"), described.get("headers") or {}, value)))
        return tuple(outputs), at

    async def _close(self, request: Frame, connection: int) -> Frame:
        channel, group = request.header["channel"], request.header["group"]
        key = str(request.header["key"]).encode()
        partition = partition_for(key, self._server.registry.get(channel).partitions)
        owner = self._server.strand_for(channel, partition)
        await self.ask(owner, owner.close_key, (connection, channel, group), key)
        return Frame(header={"closed": True})

    async def _count_ready(self, request: Frame) -> Frame:
        """How many READY members a group has right now, counted at every strand's homed consumers."""
        channel, group = request.header["channel"], request.header["group"]
        counts = [await self.ask(strand, strand.ready_members_homed, channel, group)
                  for strand in self._server.strands]
        return Frame(header={"ready": sum(counts)})

    def ready_members_homed(self, channel: str, group: str) -> int:
        return sum(1 for (connection, held_channel, held_group) in self._members
                   if (held_channel, held_group) == (channel, group)
                   and self._connections.get(connection, Connection(connection)).state
                   == MemberState.READY)

    def set_connection_state(self, connection: int, state: str) -> bool:
        """READY, DRAIN or MAINT for a connection homed here, and for its sub-members on every strand."""
        seen = self._connections.get(connection)
        if seen is None:
            return False
        seen.state = state
        for strand in self._server.strands:
            self.tell(strand, strand.set_state, connection, state)
        return True

    # ---- answers written without waiting

    def _send(self, connection: int, answer: Frame) -> None:
        """Write an answer the server held back. Its connection may have gone in the meantime.

        Written without awaiting the socket, since it runs inside another step's handling. So a client
        that has stopped reading keeps the answer in this process's memory, and one that is still
        holding bytes of it after `OUTBOUND_STALL_SECONDS` is dropped (`_drop_stalled_readers`), which
        frees them and hands the record, never committed, to another member.
        """
        writer = self._writers.get(connection)
        if writer is not None and not writer.is_closing():
            writer.write(answer.encoded())
            if writer.transport.get_write_buffer_size():
                self._unsent_since.setdefault(connection, time.monotonic())

    def drop_stalled_readers(self) -> int:
        """Drop every connection still holding bytes it was sent `OUTBOUND_STALL_SECONDS` ago."""
        now, dropped = time.monotonic(), 0
        for connection, since in list(self._unsent_since.items()):
            writer = self._writers.get(connection)
            if writer is None or writer.is_closing() or not writer.transport.get_write_buffer_size():
                del self._unsent_since[connection]
            elif now - since > OUTBOUND_STALL_SECONDS:
                log.warning("dropping connection %d: it has not read what it was sent %ds ago",
                            connection, OUTBOUND_STALL_SECONDS)
                writer.transport.abort()
                del self._unsent_since[connection]
                dropped += 1
        return dropped

    async def _drop_stalled_readers_periodically(self) -> None:
        while True:
            await asyncio.sleep(OUTBOUND_CHECK_SECONDS)
            self.drop_stalled_readers()


