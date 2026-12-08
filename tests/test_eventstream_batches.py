"""Batches: a NEXT that hands several records, a COMPLETE of several steps, and produces sent together."""
import asyncio
import contextlib

import pytest

from freestream import client as client_module
from freestream import strand as strand_module
from freestream.client import FreeStreamClient, Output
from freestream.consumer import Consumer, Registration
from freestream.interface.channel import Channel, Delivery
from freestream.protocol import TAKES_BATCHES
from freestream.registry import PartitionNotHeldError, RequestRefusedError
from freestream.server import EventStreamServer
from freestream.state_log import StateLog
from tests.eventually import eventually

_TOPICS = (("work", 1, "competing"), ("wide", 4, "competing"), ("done", 1, "competing"),
           ("pages", 2, "keyed"))


@contextlib.asynccontextmanager
async def _serving(tmp_path):
    running = EventStreamServer(tmp_path / "log")
    for name, partitions, delivery in _TOPICS:
        running.define_topic(name, partitions=partitions, delivery=delivery)
    ready = asyncio.Event()
    serving = asyncio.create_task(running.serve(tmp_path / "es.sock", ready=ready))
    await ready.wait()
    clients: list[FreeStreamClient] = []

    def connect():
        clients.append(FreeStreamClient(tmp_path / "es.sock"))
        return clients[-1]
    try:
        yield running, connect
    finally:
        for client in clients:
            await client.close()
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        running.close()


@pytest.fixture
def counted(monkeypatch):
    """How many requests the strands answered and how many COMPLETE entries they wrote."""
    counts = {"requests": 0, "entries": 0}
    answer, write_complete = strand_module.Strand._answer, StateLog.write_complete

    async def counting_answer(self, *args):
        counts["requests"] += 1
        return await answer(self, *args)

    def counting_write_complete(self, entry):
        counts["entries"] += 1
        return write_complete(self, entry)
    monkeypatch.setattr(strand_module.Strand, "_answer", counting_answer)
    monkeypatch.setattr(StateLog, "write_complete", counting_write_complete)
    return counts


async def _produce(client, channel, count, *, key=None):
    for number in range(count):
        await client.produce(channel, value=f"record {number}".encode(), key=key)


async def test_a_batch_is_handed_counted_and_completed_in_two_requests(tmp_path, counted):
    async with _serving(tmp_path) as (_running, connect):
        producer, worker = connect(), connect()
        await _produce(producer, "work", 5)
        await worker.hello()
        requests_before = counted["requests"]
        taken = await worker.take_many("work", "workers", 10, wait=False)
        results = await worker.complete_many(
            "work", "workers", [(partition, record.offset + 1, [Output("done", record.value)])
                                for partition, record, _started in taken])
        requests = counted["requests"] - requests_before
        after = await worker.take_many("work", "workers", 10, wait=False)
        reader = connect()
        outputs = [record.value for _partition, record, _started
                   in await reader.take_many("done", "readers", 10, wait=False)]

    assert [(record.offset, started) for _partition, record, started in taken] == [(n, 1) for n in range(5)]
    assert [len(placements) for placements in results] == [1] * 5
    assert requests == 2
    assert after == []
    assert outputs == [f"record {number}".encode() for number in range(5)]


async def test_a_record_started_before_is_handed_alone(tmp_path):
    """A consumer that took a batch and died leaves every record in it started once. The next member is
    handed the first of them alone, so a record that kills its consumer cannot take the batch with it."""
    async with _serving(tmp_path) as (_running, connect):
        producer, first = connect(), connect()
        await _produce(producer, "work", 4)
        assert len(await first.take_many("work", "workers", 10, wait=False)) == 4
        await first.close()
        second = connect()
        alone = await second.take_many("work", "workers", 10, wait=False)
        await second.complete_many("work", "workers", [(alone[0][0], alone[0][1].offset + 1, [])])
        next_alone = await second.take_many("work", "workers", 10, wait=False)

    assert [(record.offset, started) for _partition, record, started in alone] == [(0, 2)]
    assert [(record.offset, started) for _partition, record, started in next_alone] == [(1, 2)]


async def test_a_waiting_batch_is_answered_by_the_records_that_arrive(tmp_path):
    async with _serving(tmp_path) as (_running, connect):
        producer, worker = connect(), connect()
        waiting = asyncio.create_task(worker.take_many("work", "workers", 10))
        await asyncio.sleep(0.05)
        await _produce(producer, "work", 1)
        taken = await asyncio.wait_for(waiting, 5)

    assert [(record.value, started) for _partition, record, started in taken] == [(b"record 0", 1)]


async def test_steps_on_one_partition_complete_in_order_as_one_entry(tmp_path, counted):
    async with _serving(tmp_path) as (_running, connect):
        producer, worker = connect(), connect()
        await _produce(producer, "work", 3)
        taken = await worker.take_many("work", "workers", 3, wait=False)
        await worker.complete_many("work", "workers", [(partition, record.offset + 1, [])
                                                      for partition, record, _started in taken])
        entries = counted["entries"]

    assert entries == 1


async def test_a_step_behind_the_one_before_it_refuses_the_batch(tmp_path):
    async with _serving(tmp_path) as (_running, connect):
        producer, worker = connect(), connect()
        await _produce(producer, "work", 3)
        taken = await worker.take_many("work", "workers", 3, wait=False)
        partition = taken[0][0]
        results = await worker.complete_many("work", "workers", [(partition, 3, []), (partition, 1, [])])
        again = await worker.take_many("work", "workers", 3, wait=False)

    assert all(isinstance(result, RequestRefusedError) for result in results)
    assert [record.offset for _partition, record, _started in again][:1] == [0]


async def test_a_step_on_a_partition_the_member_does_not_hold_is_refused_alone(tmp_path):
    async with _serving(tmp_path) as (running, connect):
        producer, worker = connect(), connect()
        await _produce(producer, "wide", 8)
        taken = await worker.take_many("wide", "workers", 1, wait=False)
        partition, record, _started = taken[0]
        elsewhere = next(other for other in range(4)
                         if running.strand_for("wide", other) is not running.strand_for("wide", partition))
        results = await worker.complete_many("wide", "workers", [(partition, record.offset + 1, []),
                                                                 (elsewhere, 1, [])])

    assert results[0] == []
    assert isinstance(results[1], PartitionNotHeldError)


async def test_produces_made_at_once_go_out_together(tmp_path, monkeypatch, counted):
    monkeypatch.setattr(client_module, "PRODUCE_REQUESTS_IN_FLIGHT", 1)
    async with _serving(tmp_path) as (_running, connect):
        producer = connect()
        await producer.hello()
        requests_before = counted["requests"]
        placements = await asyncio.gather(*(producer.produce("work", value=f"record {number}".encode())
                                            for number in range(50)))
        requests = counted["requests"] - requests_before

    assert [offset for _partition, offset in placements] == list(range(50))
    assert requests == 2


async def test_a_refused_produce_in_a_batch_fails_alone(tmp_path, monkeypatch):
    monkeypatch.setattr(client_module, "PRODUCE_REQUESTS_IN_FLIGHT", 1)
    async with _serving(tmp_path) as (_running, connect):
        producer = connect()
        await producer.hello()
        outcomes = await asyncio.gather(
            producer.produce("work", value=b"first"), producer.produce("work", value=b"second"),
            producer.produce("work", value=b"keyed", key="doc-1"), producer.produce("work", value=b"third"),
            return_exceptions=True)

    assert isinstance(outcomes[2], RequestRefusedError)
    assert [outcome[1] for outcome in (outcomes[0], outcomes[1], outcomes[3])] == [0, 1, 2]


def _registration(handler, **settings):
    return Registration(channel=Channel("work", Delivery.COMPETING, partitions=1), group="workers",
                        handler=handler, batch_size=10, **settings)


async def test_a_consumer_completes_a_batch_up_to_the_record_whose_handler_failed(tmp_path):
    handled = []

    async def handler(record):
        handled.append(record.value)
        if record.value == b"record 2":
            raise ValueError("this record fails")

    async with _serving(tmp_path) as (_running, connect):
        producer, worker = connect(), connect()
        await _produce(producer, "work", 5)
        consumer = Consumer(_registration(handler), worker)
        first = await consumer.drain()
        second = await consumer.drain()

    assert first == 2
    assert handled == [b"record 0", b"record 1", b"record 2", b"record 2"], "record 2 came back alone"
    assert second == 0


async def test_a_batch_dead_letters_a_record_past_its_attempts(tmp_path):
    async def failing(record):
        raise ValueError("always")

    async def succeeding(record):
        return None

    async with _serving(tmp_path) as (_running, connect):
        producer, worker = connect(), connect()
        await _produce(producer, "work", 2)
        for _attempt in range(3):
            await Consumer(_registration(failing, max_attempts=3), worker).drain()
        handled = await Consumer(_registration(succeeding, max_attempts=3), worker).drain()
        dead = await connect().take_many("work.dead", "inspectors", 10, wait=False)

    assert handled == 2
    assert [record.value for _partition, record, _started in dead] == [b"record 0"]


async def test_a_keyed_batch_takes_records_from_every_partition_it_holds(tmp_path):
    async with _serving(tmp_path) as (_running, connect):
        producer, worker = connect(), connect()
        for document in ("doc-1", "doc-2", "doc-3"):
            await _produce(producer, "pages", 2, key=document)
        taken = []
        while batch := await worker.take_many("pages", "assemblers", 10, wait=False):
            taken += batch
            await worker.complete_many("pages", "assemblers", [(partition, record.offset + 1, [])
                                                              for partition, record, _started in batch])

    assert len(taken) == 6


@pytest.mark.parametrize("asked", [0, 5000])
async def test_a_batch_size_out_of_range_is_held_to_one_or_the_most(tmp_path, asked):
    async with _serving(tmp_path) as (_running, connect):
        producer, worker = connect(), connect()
        await _produce(producer, "work", 3)
        taken = await worker.take_many("work", "workers", asked, wait=False)

    assert len(taken) == (1 if asked == 0 else 3)


async def test_a_departed_consumer_leaves_no_batch_limit_behind(tmp_path):
    """Each strand notes how many records a waiting member may be handed, and drops the note with it."""
    async with _serving(tmp_path) as (running, connect):
        worker = connect()
        waiting = asyncio.create_task(worker.take_many("wide", "workers", 10))
        await eventually(lambda: any(strand._waiting_limits for strand in running.strands),
                         "the consumer never waited")
        waiting.cancel()
        await worker.close()
        await eventually(lambda: not any(strand._waiting_limits for strand in running.strands),
                         "a strand kept the departed consumer's batch limit")


async def test_a_client_sends_a_server_from_before_batches_one_record_per_request(tmp_path, monkeypatch):
    """★ A SERVER FROM BEFORE BATCHES WOULD READ A BATCHED PRODUCE AS ONE RECORD holding every body. Such a
    server leaves TAKES_BATCHES out of its HELLO answer, so the client falls back to one record per request
    for produces, takes and completes."""
    monkeypatch.setattr(client_module, "PRODUCE_REQUESTS_IN_FLIGHT", 1)
    answer = strand_module.Strand._answer

    async def answer_as_before_batches(self, request, connection, seen):
        if request.header.get("max_records") or "steps" in request.header or "records" in request.header:
            raise AssertionError(f"a batched request reached a server from before batches: {request.header}")
        answered = await answer(self, request, connection, seen)
        if isinstance(answered, strand_module.Frame):
            answered.header.pop(TAKES_BATCHES, None)
        return answered
    monkeypatch.setattr(strand_module.Strand, "_answer", answer_as_before_batches)
    async with _serving(tmp_path) as (_running, connect):
        producer, worker = connect(), connect()
        placements = await asyncio.gather(*(producer.produce("work", value=f"record {number}".encode())
                                            for number in range(5)))
        taken = await worker.take_many("work", "workers", 10, wait=False)
        results = await worker.complete_many("work", "workers", [(taken[0][0], taken[0][1].offset + 1,
                                                                  [Output("done", b"read")])])

    assert [offset for _partition, offset in placements] == list(range(5))
    assert [(record.offset, started) for _partition, record, started in taken] == [(0, 1)]
    assert results == [[[0, 0]]]

