"""Each strand's state log: what a consumed record writes, and what a restarted server replays."""
import asyncio
import contextlib
import os

import pytest

from freestream import partition_log
from freestream.client import FreeStreamClient, Output
from freestream.consumer_group import PartitionState
from freestream.sealing import Seal, UnopenableError
from freestream.server import EventStreamServer
from freestream.state_log import STATE_DIRECTORY, StateLog, group_home, recover, state_log_directory
from tests.eventually import eventually

KEY = os.urandom(32)


@contextlib.asynccontextmanager
async def _serving(root, strands=4):
    """A server over `root`, with a client connected to its socket."""
    running = EventStreamServer(root, strands=strands, key=KEY)
    for name, partitions in (("work", 8), ("done", 1)):
        with contextlib.suppress(Exception):
            running.define_topic(name, partitions=partitions, delivery="competing")
    ready = asyncio.Event()
    socket_path = root.parent / f"{root.name}.sock"
    serving = asyncio.create_task(running.serve(socket_path, ready=ready))
    await ready.wait()
    client = FreeStreamClient(socket_path)
    try:
        yield running, client
    finally:
        await client.close()
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        running.close()


async def _consume(client, count, *, outputs=()):
    for _ in range(count):
        partition, record, _started = await client.take("work", "workers", wait=False)
        await client.complete("work", "workers", partition, record.offset + 1, list(outputs))


def _files_under(root):
    """Every file under `root`, apart from the lock file a group makes once for each partition it takes."""
    return sorted(str(path.relative_to(root)) for path in root.rglob("*")
                  if path.is_file() and path.suffix != ".owner")


async def test_a_consumed_record_creates_no_file_of_its_own(tmp_path):
    """★ ONE APPEND FOR A CONSUMED RECORD. A COMPLETE used to write a journal file, rewrite the group's offset
    file by rename and write and remove a file of start counts, each a change to a directory and a flush of
    its own. Now it appends to the strand's state log, so consuming records leaves the set of files as it
    was, apart from the records themselves."""
    root = tmp_path / "log"
    async with _serving(root) as (_running, client):
        for page in range(20):
            await client.produce("work", value=f"page {page}".encode())
        await _consume(client, 1, outputs=[Output("done", b"read")])
        before = _files_under(root)
        await _consume(client, 19, outputs=[Output("done", b"read")])
        after = _files_under(root)

    assert after == before
    assert not [name for name in after if name.endswith((".offset", ".acked", ".attempts", ".complete"))]


async def test_a_restarted_server_resumes_every_group_where_it_was_with_other_strands(tmp_path):
    """The snapshot goes to whichever strand owns each partition in the new run, so a restart with a
    different strand count keeps every position and every start already counted."""
    root = tmp_path / "log"
    async with _serving(root, strands=4) as (_running, client):
        for page in range(12):
            await client.produce("work", value=f"page {page}".encode())
        await _consume(client, 7)
        _partition, started_once, first = await client.take("work", "workers", wait=False)

    async with _serving(root, strands=3) as (_running, client):
        _partition, again, second = await client.take("work", "workers", wait=False)

    assert (again.offset, first, second) == (started_once.offset, 1, 2)
    assert len(list((root / STATE_DIRECTORY).iterdir())) == 3, "the old run's logs were not removed"


async def test_a_strand_compacts_its_state_log_and_a_restart_finds_every_position(tmp_path, monkeypatch):
    """Once a strand's log rolls a segment, it writes a snapshot and drops what came before it."""
    monkeypatch.setattr(partition_log, "SEGMENT_BYTES", 2048)
    root = tmp_path / "log"
    async with _serving(root, strands=2) as (running, client):
        for page in range(60):
            await client.produce("work", value=f"page {page}".encode())
        await _consume(client, 50)
        await asyncio.sleep(0.2)
        held = [strand.state_log.bytes_held for strand in running.strands]

    recovered = recover(root, Seal(KEY))
    committed = sum(state.position for (channel, _group, _partition), state in recovered.partitions.items()
                    if channel == "work")
    assert committed == 50
    assert max(held) < 3 * 2048, "a strand never dropped the segments its snapshot replaced"


async def test_a_deleted_group_does_not_come_back_after_a_restart(tmp_path):
    root = tmp_path / "log"
    async with _serving(root) as (running, client):
        await client.produce("work", value=b"page")
        await _consume(client, 1)
        await client.close()
        await eventually(lambda: not any(running.gather("has_members", "work", "workers")),
                         "the server never let the closed consumer go")
        await asyncio.to_thread(running.delete_group, "work", "workers")

    assert not [key for key in recover(root, Seal(KEY)).partitions if key[:2] == ("work", "workers")]


async def test_the_files_from_before_the_state_log_are_taken_in_and_removed(tmp_path):
    root = tmp_path / "log"
    async with _serving(root, strands=2) as (_running, client):
        for page in range(3):
            await client.produce("work", value=f"page {page}".encode())
    home = root / "work" / "groups" / "workers"
    home.mkdir(parents=True)
    for partition in range(8):
        (home / f"{partition:04d}.offset").write_text("5")

    async with _serving(root, strands=2) as (_running, client):
        assert await client.take("work", "workers", wait=False) is None
    assert not list(home.glob("*.offset"))


async def test_a_server_stops_on_a_state_log_its_key_does_not_open(tmp_path):
    """★ A WRONG KEY MUST NOT LOOK LIKE AN EMPTY LOG. The server would start every group from offset 0 and
    delete the old logs as replaced. It stops instead, leaving the old logs where they were."""
    root = tmp_path / "log"
    async with _serving(root, strands=2) as (_running, client):
        await client.produce("work", value=b"page")
        await _consume(client, 1)
    logs = sorted((root / STATE_DIRECTORY).iterdir())

    with pytest.raises(UnopenableError):
        EventStreamServer(root, strands=2, key=os.urandom(32))

    assert sorted((root / STATE_DIRECTORY).iterdir())[:len(logs)] == logs


def test_a_forget_from_one_strand_leaves_a_group_another_strand_took_up_again(tmp_path):
    """★ THE LOGS REPLAY IN STRAND ORDER, NOT IN THE ORDER THEY WERE WRITTEN. Strand 1 forgot the group
    when it was deleted, and strand 0 then wrote its position after a consumer joined it again. Strand 1's
    log replays last, so its FORGET reaches only the partitions strand 1 wrote."""
    seal = Seal(KEY)
    home = group_home(tmp_path, "work", "workers")
    StateLog(state_log_directory(tmp_path, 1, 1), seal).forget_group("work", "workers")
    StateLog(state_log_directory(tmp_path, 1, 0), seal).write_partition(home, 0, PartitionState(position=5))

    assert recover(tmp_path, seal).partitions[("work", "workers", 0)].position == 5


def test_a_forget_drops_the_partitions_its_own_log_wrote(tmp_path):
    seal = Seal(KEY)
    home = group_home(tmp_path, "work", "workers")
    state_log = StateLog(state_log_directory(tmp_path, 1, 0), seal)
    state_log.write_partition(home, 0, PartitionState(position=5))
    state_log.forget_group("work", "workers")
    state_log.write_partition(group_home(tmp_path, "done", "workers"), 0, PartitionState(position=2))
    state_log.forget_topic("done")

    assert recover(tmp_path, seal).partitions == {}
