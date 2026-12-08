"""Each strand's state log: every change to its groups' state, appended, and read back only on starting.

For each consumed record, the server used to change four files. It wrote the COMPLETE that finished the record
to a journal file of its own, then rewrote the group's offset file by rename, then wrote and removed again the
file of start counts. At the end it deleted the journal file. Each create, rename and delete changed a
directory, so each flush also synced the directories, and a COMPLETE waited on two flushes. Under consumer
load on the development box, the server spent about a quarter of its CPU and most of its waiting on that
filesystem work (2026-12-08).

Kafka keeps the same state as records appended to a log of its own, `__consumer_offsets`, compacted in the
background and read back when a broker starts. We do the same, one log per strand, on the partition log every
topic already uses, so the state log is sealed, checksummed and cut back to its last whole record after a
crash like any topic:

    <root>/.state/<run>-<strand>/            one strand's state log, as a partition log's segments

  · PARTITION    a group partition's whole state: position, acked set and start counts. A commit and a
                 start each append one; the last one for a group partition is its state.
  · COMPLETE     a COMPLETE as the journal kept it: the commit plan, and every output with its body. The
                 append is the moment the COMPLETE happened, as the journal file's rename was.
  · LANDED       which of an entry's outputs have landed, written when an attempt to land them failed.
  · DONE         every output of an entry has landed, so a replay need not do anything for that entry.
  · FORGET-GROUP and FORGET-TOPIC   a group or a topic the operator removed: its state goes with it.

★ THE SERVER READS THE LOGS ONLY AS IT STARTS. A strand keeps its groups' state in memory
(`GroupPositions`) and only appends here. When the server starts, it replays every state log from the run
before, in the order they were written, then finishes any COMPLETE that had not landed, and writes the state
it found as the first records of each strand's new log. Only once those are on the disk does it delete the
old logs, so a server killed while starting finds the old logs still there and replays both. The new run's
strand count may differ from the old one's, since the snapshot is written to whichever strand now owns each
partition.

★ A STRAND COMPACTS ITS LOG ONCE IT ROLLS A SEGMENT. It appends the state of every group partition it holds,
and every COMPLETE not yet finished, then waits for the flush and drops the segments before that snapshot. A
segment is 16 MB, so a strand writes its snapshot once for every 16 MB it appends.
"""
from __future__ import annotations

import contextlib
import json
import logging
import shutil
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path

from .consumer_group import PartitionState, state_after
from .journal import JOURNAL_DIRECTORY, JournalEntry, pending_entries
from .partition_log import PartitionLog
from .record import Record, Sealer
from .sealing import UnopenableError

log = logging.getLogger(__name__)

#: The directory under the server's root that holds every strand's state log. Its name starts with a dot,
#: which no topic name may start with (`registry.is_valid_name`), so it can never collide with a topic.
STATE_DIRECTORY = ".state"

#: How many bytes of a state log the server reads into memory at once while it replays the log on starting.
REPLAY_BUDGET_BYTES = 4 * 1024 * 1024

#: The width of the run number in a state log's directory name, so a sorted listing is in run order.
_RUN_DIGITS = 10

#: The width of the strand number in a state log's directory name.
_STRAND_DIGITS = 3

#: The suffixes of the files a group kept for each partition before the state log, read once on the first
#: start after an upgrade and then removed.
_LEGACY_OFFSET_SUFFIX = ".offset"
_LEGACY_ACKED_SUFFIX = ".acked"
_LEGACY_ATTEMPTS_SUFFIX = ".attempts"
_LEGACY_SUFFIXES = (_LEGACY_OFFSET_SUFFIX, _LEGACY_ACKED_SUFFIX, _LEGACY_ATTEMPTS_SUFFIX)


class StateRecord(StrEnum):
    """The type of a record in a state log, stored as the record's key."""

    PARTITION = "partition"
    COMPLETE = "complete"
    LANDED = "landed"
    DONE = "done"
    FORGET_GROUP = "forget-group"
    FORGET_TOPIC = "forget-topic"


#: A group partition, as the state log names it: (channel, group, partition).
GroupPartition = tuple[str, str, int]


def group_home(root: Path, channel: str, group: str) -> Path:
    """The directory a group keeps for a channel: where its partitions' lock files are."""
    return root / channel / "groups" / group


def _channel_and_group(home: Path) -> tuple[str, str]:
    return home.parent.parent.name, home.name


class StateLog:
    """One strand's state log, appended to from that strand's thread alone."""

    def __init__(self, directory: Path, seal: Sealer | None) -> None:
        self.directory = directory
        self._log = PartitionLog(directory, seal=seal)
        #: Called once when the log rolls a segment, so its strand compacts it; reset by `compacted`.
        self.when_full: Callable[[], None] | None = None
        self._full = False

    @property
    def next_offset(self) -> int:
        return self._log.next_offset

    @property
    def bytes_held(self) -> int:
        return self._log.bytes_held

    def write_partition(self, home: Path, partition: int, state: PartitionState) -> None:
        channel, group = _channel_and_group(home)
        self._append(StateRecord.PARTITION, json.dumps(
            {"channel": channel, "group": group, "partition": partition, "position": state.position,
             "acked": sorted(state.acked), "starts": state.starts}, separators=(",", ":")).encode())

    def write_complete(self, entry: JournalEntry) -> None:
        self._append(StateRecord.COMPLETE, entry.encoded())

    def write_landed(self, entry: JournalEntry) -> None:
        self._append(StateRecord.LANDED, json.dumps(
            {"entry_id": entry.entry_id,
             "landed": {str(number): list(placement) for number, placement in entry.landed.items()}},
            separators=(",", ":")).encode())

    def write_done(self, entry: JournalEntry) -> None:
        self._append(StateRecord.DONE, entry.entry_id.encode())

    def forget_group(self, channel: str, group: str) -> None:
        self._append(StateRecord.FORGET_GROUP, json.dumps({"channel": channel, "group": group}).encode())

    def forget_topic(self, channel: str) -> None:
        self._append(StateRecord.FORGET_TOPIC, channel.encode())

    def drop_before(self, offset: int) -> None:
        """Delete every segment wholly before `offset`: what a snapshot written from there replaced."""
        self._log.drop_segments_before(offset)

    def compacted(self) -> None:
        self._full = False

    def _append(self, record_type: StateRecord, value: bytes) -> None:
        self._log.append(Record(value=value, key=record_type.encode()))
        if self._log.segment_count > 1 and not self._full:
            self._full = True
            if self.when_full is not None:
                self.when_full()


@dataclass
class RecoveredState:
    """What the state logs, and any files from before them, say the server was doing when it stopped."""

    partitions: dict[GroupPartition, PartitionState] = field(default_factory=dict)
    #: Every COMPLETE whose outputs had not all landed, in the order it was written.
    pending: dict[str, JournalEntry] = field(default_factory=dict)
    #: The state logs, legacy files and journal entries read, to delete once the new run's logs are flushed.
    retired: list[Path] = field(default_factory=list)
    #: The group partitions that the log being replayed wrote. The server applies that log's FORGETs to
    #: these alone.
    written_by_this_log: set[GroupPartition] = field(default_factory=set)

    def apply(self, record_type: str, value: bytes) -> None:
        """Replay one state log record."""
        if record_type == StateRecord.PARTITION:
            described = json.loads(value)
            key = (described["channel"], described["group"], described["partition"])
            self.partitions[key] = PartitionState(described["position"], set(described["acked"]),
                                                  described["starts"])
            self.written_by_this_log.add(key)
        elif record_type == StateRecord.COMPLETE:
            self.apply_complete(JournalEntry.decoded(value))
        elif record_type == StateRecord.LANDED:
            described = json.loads(value)
            entry = self.pending.get(described["entry_id"])
            if entry is not None:
                entry.landed.update({int(number): (placement[0], placement[1])
                                     for number, placement in described["landed"].items()})
        elif record_type == StateRecord.DONE:
            self.pending.pop(value.decode(), None)
        elif record_type == StateRecord.FORGET_GROUP:
            described = json.loads(value)
            self._forget(lambda key: key[:2] == (described["channel"], described["group"]))
        elif record_type == StateRecord.FORGET_TOPIC:
            channel = value.decode()
            self._forget(lambda key: key[0] == channel)
        else:
            log.error("a state log holds a record of unknown type %r; it is skipped", record_type)

    def _forget(self, matches: Callable[[GroupPartition], bool]) -> None:
        """Drop the matching partitions this log wrote.

        ★ THE SERVER APPLIES A FORGET ONLY TO ITS OWN LOG'S PARTITIONS. Every strand writes a FORGET when a
        group or topic goes. However, the server replays the logs one strand after another, not in the
        order the strands wrote them. If we deleted a group and consumed it again on strand 0, the server
        would otherwise replay strand 1's older FORGET later, drop the group's new position and start the
        group again from offset 0. Within a run one strand owns each partition, and each run starts by
        writing every partition's state into its owner's log. Any FORGET that should apply to a partition
        still alive is therefore in the same log as that partition's records.
        """
        for key in [key for key in self.written_by_this_log if matches(key)]:
            self.partitions.pop(key, None)
            self.written_by_this_log.discard(key)

    def apply_complete(self, entry: JournalEntry) -> None:
        """Commit a COMPLETE's input as the live server did, and hold the entry until its outputs land."""
        key = (entry.channel, entry.group, entry.plan.partition)
        after = state_after(self.partitions.get(key, PartitionState()), entry.plan)
        if after is not None:
            self.partitions[key] = after
        self.written_by_this_log.add(key)
        self.pending[entry.entry_id] = entry


def recover(root: Path, seal: Sealer | None) -> RecoveredState:
    """Replay the files from before the state log, then every state log, in the order they were written."""
    recovered = RecoveredState()
    _read_legacy_group_files(root, recovered)
    for path, entry in pending_entries(root, seal):
        recovered.apply_complete(entry)
        recovered.retired.append(path)
    state = root / STATE_DIRECTORY
    if state.is_dir():
        for directory in sorted(path for path in state.iterdir() if path.is_dir()):
            _replay_log(directory, seal, recovered)
            recovered.retired.append(directory)
    return recovered


def _replay_log(directory: Path, seal: Sealer | None, recovered: RecoveredState) -> None:
    """Replay one state log into `recovered`.

    ★ THE SERVER STOPS WHEN NONE OF A LOG'S RECORDS OPENS. The partition log treats a record that does not
    open as damaged and skips it, which is the behavior we want for a topic. Under the wrong key, the server
    would then replay a state log as empty, start every group from offset 0 and delete the old logs as
    replaced. It therefore raises an error and stops before it deletes anything. One damaged record among
    records that open is lost, which the partition log reports as an error.
    """
    state_log = PartitionLog(directory, seal=seal)
    recovered.written_by_this_log = set()
    offset, replayed = state_log.first_offset, 0
    while records := state_log.read_from(offset, max_bytes=REPLAY_BUDGET_BYTES):
        for record in records:
            recovered.apply((record.key or b"").decode(), record.value)
        replayed += len(records)
        offset = records[-1].offset + 1
    if replayed == 0 and state_log.next_offset > state_log.first_offset:
        raise UnopenableError(f"{directory}: no record in this state log opens under the server's key")


def _read_legacy_group_files(root: Path, recovered: RecoveredState) -> None:
    """Take each group partition's state from the files a server before the state log kept.

    Read on the first start after the upgrade; the server removes them once the state they held is in the
    new run's state logs, so every later start finds no such files.
    """
    if not root.is_dir():
        return
    for groups in root.glob("*/groups"):
        channel = groups.parent.name
        for home in (path for path in groups.iterdir() if path.is_dir()):
            for path in home.iterdir():
                if path.suffix not in _LEGACY_SUFFIXES:
                    continue
                partition = int(path.stem)
                state = recovered.partitions.setdefault((channel, home.name, partition), PartitionState())
                if path.suffix == _LEGACY_OFFSET_SUFFIX:
                    state.position = int(path.read_text())
                elif path.suffix == _LEGACY_ACKED_SUFFIX:
                    state.acked = set(json.loads(path.read_text()))
                else:
                    state.starts = json.loads(path.read_text())
                recovered.retired.append(path)
    for state in recovered.partitions.values():
        # An acked offset the position has passed is the trace of a crash between two of the old files.
        state.acked = {offset for offset in state.acked if offset >= state.position}


def next_run(root: Path) -> int:
    """The number of the run starting now: one past the newest state log's."""
    state = root / STATE_DIRECTORY
    runs = [int(path.name.split("-")[0]) for path in state.iterdir()] if state.is_dir() else []
    return max(runs, default=0) + 1


def state_log_directory(root: Path, run: int, strand: int) -> Path:
    return root / STATE_DIRECTORY / f"{run:0{_RUN_DIGITS}d}-{strand:0{_STRAND_DIGITS}d}"


def retire(paths: list[Path], root: Path) -> None:
    """Delete what the new run's state logs replaced: old logs, legacy group files and journal entries."""
    for path in paths:
        if path.is_dir():
            shutil.rmtree(path, ignore_errors=True)
        else:
            path.unlink(missing_ok=True)
    with contextlib.suppress(OSError):
        (root / JOURNAL_DIRECTORY).rmdir()
