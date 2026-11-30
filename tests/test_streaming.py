"""The prefetching stream and the re-batcher (criterion 6): the identical exception crosses threads, a stopped producer
reads no further, no thread outlives the stream, the source is always closed, and close failures are never lost."""

import collections.abc
import logging
import threading
import time
from collections.abc import Callable, Generator, Iterator
from pathlib import Path

import numpy as np
import pytest

from dare.contract import Batch
from dare.errors import StreamError
from dare.readers.base import NoOptions, Reader
from dare.schema import Column, Dtype, Role
from dare.streaming import Prefetcher, rebatch, stream

PREFETCH = [0, 1, 2]


class ReadFailure(Exception):
    pass


class ConsumeFailure(Exception):
    pass


class CloseFailure(Exception):
    pass


class Probe:
    """What a source saw: its reads, and whether its cleanup ran."""

    def __init__(self) -> None:
        self.reads = 0
        self.closed = False


def unit(start: int, rows: int = 2) -> Batch:
    return Batch({"x": np.arange(start, start + rows, dtype=np.int64)})


def source(
    probe: Probe,
    total: int | None = None,
    fail_after: int | None = None,
    error: BaseException | None = None,
    close_error: BaseException | None = None,
    wait: Callable[[], object] | None = None,
) -> Generator[Batch, None, None]:
    """Batches of two rows; it raises `error` after `fail_after` reads, calls `wait` inside its second read, and
    raises `close_error` from its cleanup."""
    try:
        while total is None or probe.reads < total:
            if probe.reads == fail_after and error is not None:
                raise error
            if probe.reads == 1 and wait is not None:
                wait()
            probe.reads += 1
            yield unit(2 * probe.reads)
    finally:
        probe.closed = True
        if close_error is not None:
            raise close_error


@pytest.fixture(autouse=True)
def no_thread_left(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[threading.ExceptHookArgs]]:
    """After every test: no new thread alive, and nothing reached `threading.excepthook`."""
    hooked: list[threading.ExceptHookArgs] = []
    monkeypatch.setattr(threading, "excepthook", hooked.append)
    before = set(threading.enumerate())
    yield hooked
    assert set(threading.enumerate()) <= before
    assert hooked == []


@pytest.mark.parametrize("prefetch", PREFETCH)
def test_producer_error_reaches_the_consumer_identical(prefetch: int) -> None:
    probe, error = Probe(), ReadFailure("unit 3 is corrupt")
    stream_ = Prefetcher(source(probe, fail_after=3, error=error), prefetch)
    with pytest.raises(ReadFailure) as caught, stream_ as batches:
        for _ in batches:
            pass
    assert caught.value is error
    assert probe.reads == 3
    assert probe.closed


@pytest.mark.parametrize("prefetch", PREFETCH)
def test_consumer_error_while_the_producer_is_blocked(prefetch: int) -> None:
    probe, error = Probe(), ConsumeFailure("cannot write")
    blocked = threading.Event()

    def wait() -> None:
        blocked.set()
        time.sleep(0.3)

    with pytest.raises(ConsumeFailure) as caught, Prefetcher(source(probe, wait=wait), prefetch) as batches:
        next(batches)
        if prefetch:
            assert blocked.wait(5)
        raise error
    assert caught.value is error
    assert probe.closed


@pytest.mark.parametrize("prefetch", PREFETCH)
def test_stopped_producer_reads_no_further_unit(prefetch: int) -> None:
    probe = Probe()
    with Prefetcher(source(probe), prefetch) as batches:
        for consumed, _ in enumerate(batches, 1):
            if consumed == 3:
                break
    assert probe.reads <= 3 + prefetch + 1
    assert probe.closed


@pytest.mark.parametrize("prefetch", PREFETCH)
def test_close_failure_is_raised_when_nothing_propagates(prefetch: int) -> None:
    probe, close_error = Probe(), CloseFailure("cannot release the file")
    with pytest.raises(CloseFailure) as caught, Prefetcher(source(probe, close_error=close_error), prefetch) as batches:
        next(batches)
    assert caught.value is close_error


@pytest.mark.parametrize("prefetch", PREFETCH)
def test_close_failure_is_attached_when_an_error_propagates(prefetch: int, caplog: pytest.LogCaptureFixture) -> None:
    probe, error, close_error = Probe(), ConsumeFailure("cannot write"), CloseFailure("cannot release the file")
    stream_ = Prefetcher(source(probe, close_error=close_error), prefetch)
    with pytest.raises(ConsumeFailure) as caught, stream_ as batches:
        next(batches)
        raise error
    assert caught.value is error
    assert any(repr(close_error) in note for note in error.__notes__)
    assert [record.levelno for record in caplog.records] == [logging.ERROR]


class _Brittle(collections.abc.Generator[Batch, None, None]):
    """A source whose read fails and whose close fails too, which a plain generator cannot do (a generator that raised
    is finished, so its close does nothing)."""

    def __init__(self, error: BaseException, close_error: BaseException) -> None:
        self.error = error
        self.close_error = close_error

    def send(self, value: None) -> Batch:
        raise self.error

    def throw(self, *args: object) -> Batch:
        raise self.error

    def close(self) -> None:
        raise self.close_error


def test_close_failure_after_a_read_failure_is_attached_to_it(caplog: pytest.LogCaptureFixture) -> None:
    error, close_error = ReadFailure("corrupt"), CloseFailure("cannot release the file")
    with pytest.raises(ReadFailure) as caught, Prefetcher(_Brittle(error, close_error), 1) as batches:
        list(batches)
    assert caught.value is error
    assert any(repr(close_error) in note for note in error.__notes__)
    assert [record.levelno for record in caplog.records] == [logging.ERROR]


def test_producer_outliving_the_join_timeout(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    monkeypatch.setattr("dare.streaming.PRODUCER_JOIN_TIMEOUT_S", 0.05)
    release = threading.Event()
    try:
        with pytest.raises(StreamError, match="did not stop"), Prefetcher(source(Probe(), wait=release.wait), 1) as it:
            next(it)
        assert any(record.levelno == logging.ERROR for record in caplog.records)

        error = ConsumeFailure("cannot write")
        with pytest.raises(ConsumeFailure) as caught, Prefetcher(source(Probe(), wait=release.wait), 1) as it:
            next(it)
            raise error
        assert caught.value is error
        assert any("stopping the producer failed" in note for note in error.__notes__)
    finally:
        release.set()
        for thread in threading.enumerate():
            if thread.name == "dare-producer":
                thread.join(5)


@pytest.mark.parametrize("prefetch", [1, 2])
def test_an_ended_stream_stays_ended(prefetch: int) -> None:
    with Prefetcher(source(Probe(), total=3), prefetch) as batches:
        assert len(list(batches)) == 3
        with pytest.raises(StopIteration):
            next(batches)
    error = ReadFailure("corrupt")
    with Prefetcher(source(Probe(), fail_after=1, error=error), prefetch) as batches:
        next(batches)
        with pytest.raises(ReadFailure):
            next(batches)
        with pytest.raises(StopIteration):
            next(batches)
    with Prefetcher(source(Probe()), prefetch) as batches:
        next(batches)  # left early, as by a break
    assert isinstance(next_outcome(batches), StopIteration)
    with pytest.raises(ConsumeFailure), Prefetcher(source(Probe()), prefetch) as batches:
        next(batches)
        raise ConsumeFailure("stop")
    assert isinstance(next_outcome(batches), StopIteration)


def next_outcome(iterator: Iterator[Batch]) -> BaseException | None:
    """What `next(iterator)` raises, called in a helper thread so that a call that blocks fails the test instead of
    hanging it."""
    outcome: list[BaseException | None] = []

    def call() -> None:
        try:
            next(iterator)
        except BaseException as exc:  # delivered to the calling test, which asserts on it
            outcome.append(exc)
        else:
            outcome.append(None)

    thread = threading.Thread(target=call, daemon=True)
    thread.start()
    thread.join(5)
    assert outcome, "next() blocked after the stream had ended"
    return outcome[0]


def test_prefetching_stream_iterated_outside_its_with_block() -> None:
    with pytest.raises(StreamError, match="inside its with block"):
        next(Prefetcher(source(Probe()), 2))


class _CountingReader(Reader):
    """A reader of in-memory units that records whether its handle was released."""

    name = "counting"
    released = False

    def _find(self) -> list[Path]:
        return [Path(self.source)]

    def _iter_raw(self) -> Generator[dict[str, np.ndarray], None, None]:
        try:
            for start in range(0, 100, 3):
                yield {"x": np.arange(start, start + 3, dtype=np.int64)}
        finally:
            type(self).released = True


def test_closing_the_outer_chain_closes_the_reader() -> None:
    columns = (Column(name="x", dtype=Dtype.INT64, role=Role.VALUE),)
    reader = _CountingReader("memory", NoOptions(), columns, 4)
    chain = rebatch(reader.batches(), 4)
    assert next(chain).rows == 4
    chain.close()
    assert _CountingReader.released


def test_rebatch_sizes_and_values() -> None:
    incoming = [unit(0, 5), unit(5, 3), unit(8, 4)]
    out = list(rebatch(iter_batches(incoming), 4))
    assert [batch.rows for batch in out] == [4, 4, 4]
    assert np.concatenate([batch["x"] for batch in out]).tolist() == list(range(12))
    assert out[2] is incoming[2]  # a full batch arriving with an empty buffer passes through


def test_rebatch_skips_zero_row_batches_and_emits_no_empty_batch() -> None:
    out = list(rebatch(iter_batches([unit(0, 0), unit(0, 3), unit(3, 0), unit(3, 2)]), 4))
    assert [batch.rows for batch in out] == [4, 1]
    assert list(rebatch(iter_batches([unit(0, 0)]), 4)) == []


def test_rebatch_slices_a_large_batch_into_views() -> None:
    big = unit(0, 10)
    out = list(rebatch(iter_batches([big]), 4))
    assert [batch.rows for batch in out] == [4, 4, 2]
    assert all(np.shares_memory(batch["x"], big["x"]) for batch in out)


@pytest.mark.parametrize("prefetch", PREFETCH)
def test_stream_composes_rebatch_and_prefetch(prefetch: int) -> None:
    with stream(source(Probe(), total=5), 3, prefetch) as batches:
        assert [batch.rows for batch in batches] == [3, 3, 3, 1]


def iter_batches(batches: list[Batch]) -> Generator[Batch, None, None]:
    yield from batches
