"""Batch streaming: a re-batcher that normalizes any granularity, and a prefetching producer/consumer.

`stream` is the one composition used by every task, dare's two and a project's, and the benchmark. With `prefetch == 0`
the source runs in the calling thread. With `prefetch > 0` one daemon thread produces: a semaphore bounds the batches in
flight to `prefetch`, a simple queue carries them and one end marker. Every exception the producer meets reaches the
consumer as the identical object. When the consumer stops, normally or by an exception, the producer stops too and
closes the source in its own thread, or a `StreamError` reports a producer that does not stop within
`PRODUCER_JOIN_TIMEOUT_S` (30 s); an error is never swallowed and a propagating exception is never replaced.
"""

import logging
import queue
import threading
from collections.abc import Generator
from dataclasses import dataclass
from types import TracebackType
from typing import Self

import numpy as np

from dare.constants import PRODUCER_JOIN_TIMEOUT_S, PRODUCER_POLL_S
from dare.contract import Batch
from dare.errors import StreamError

logger = logging.getLogger(__name__)


def stream(batches: Generator[Batch, None, None], batch_rows: int, prefetch: int) -> "Prefetcher":
    """`batches` re-cut to exactly `batch_rows` rows (the last one of each partition shorter) and prefetched `prefetch`
    deep."""
    return Prefetcher(rebatch(batches, batch_rows), prefetch)


class Prefetcher:
    """Context manager and iterator over `source`; memory holds at most `prefetch` queued batches, one in production
    and one in use."""

    def __init__(self, source: Generator[Batch, None, None], prefetch: int) -> None:
        self._source = source
        self._prefetch = prefetch
        self._ended = False
        self._stop = threading.Event()
        self._slots = threading.Semaphore(prefetch)
        self._queue: queue.SimpleQueue[Batch | _End] = queue.SimpleQueue()
        self._thread: threading.Thread | None = None

    def __enter__(self) -> Self:
        if self._prefetch > 0:
            self._thread = threading.Thread(target=self._produce, name="dare-producer", daemon=True)
            self._thread.start()
        return self

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> Batch:
        if self._prefetch == 0:
            return next(self._source)
        if self._ended:
            raise StopIteration
        if self._thread is None:
            raise StreamError("iterate a prefetching stream inside its with block")
        item = self._queue.get()
        if isinstance(item, _End):
            self._ended = True
            if item.error is None:
                raise StopIteration
            raise item.error
        self._slots.release()
        return item

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        if self._thread is None:
            self._close_here(exc)
            return
        self._stop.set()
        self._slots.release()  # wakes a producer waiting for a slot
        self._thread.join(PRODUCER_JOIN_TIMEOUT_S)
        alive = self._thread.is_alive()
        pending = None if alive or self._ended else self._unreceived()
        self._ended = True  # a later `next` stops at once instead of waiting on a drained queue or a stuck producer
        if alive:
            failure = StreamError(f"the producer thread did not stop within {PRODUCER_JOIN_TIMEOUT_S} s")
            logger.error("%s", failure)
            _raise_or_attach(failure, exc, "stopping the producer failed")
            return
        if pending is not None:
            _raise_or_attach(pending, exc, "the producer failed after the consumer stopped")

    def _produce(self) -> None:
        error: BaseException | None = None
        try:
            while not self._stop.is_set():
                batch = next(self._source, None)
                if batch is None or not self._acquire():
                    break
                self._queue.put(batch)
        except BaseException as exc:  # re-raised in the consumer: the end marker carries it across threads
            error = exc
        self._queue.put(_End(self._close(error)))

    def _acquire(self) -> bool:
        """A free slot, polled so a stop request is seen; False once stopped, also right after an acquire."""
        while not self._stop.is_set():
            if self._slots.acquire(timeout=PRODUCER_POLL_S):
                return not self._stop.is_set()
        return False

    def _close(self, error: BaseException | None) -> BaseException | None:
        """Close the source in the producer's thread, where it runs; return the error to deliver."""
        try:
            self._source.close()
        except BaseException as close_error:  # delivered or attached, never dropped
            if error is None:
                return close_error
            _attach(close_error, error, "closing the batch source also failed")
        return error

    def _close_here(self, propagating: BaseException | None) -> None:
        try:
            self._source.close()
        except BaseException as close_error:  # raised, or attached to the propagating exception
            _raise_or_attach(close_error, propagating, "closing the batch source failed")

    def _unreceived(self) -> BaseException | None:
        """The error of the end marker the consumer never took (the producer failed after the consumer stopped). A
        joined producer's last item is always its end marker, so the batches before it are dropped."""
        item = self._queue.get_nowait()
        while not isinstance(item, _End):
            item = self._queue.get_nowait()
        return item.error


@dataclass(frozen=True)
class _End:
    """The producer's last item: `None` after a clean end, else the exception that ended it."""

    error: BaseException | None


def _raise_or_attach(failure: BaseException, propagating: BaseException | None, message: str) -> None:
    if propagating is None:
        raise failure
    _attach(failure, propagating, message)


def _attach(failure: BaseException, target: BaseException, message: str) -> None:
    logger.error("%s: %r", message, failure)
    target.add_note(f"{message}: {failure!r}")


def rebatch(batches: Generator[Batch, None, None], batch_rows: int) -> Generator[Batch, None, None]:
    """`batches` re-cut to exactly `batch_rows` rows, the last one of each partition shorter; zero-row batches are
    skipped.

    A batch never spans two partitions: the rows held are emitted when a batch of another partition arrives, so a
    stream of one partition is cut as if it had none. A batch of `batch_rows` rows arriving with an empty buffer passes
    through unchanged; slices are views, and rows spanning two incoming batches are concatenated. Memory holds at most
    one incoming and one outgoing batch. Closing this generator closes `batches`.
    """
    pending: list[Batch] = []
    held = 0
    try:
        for batch in batches:
            if not batch.rows:
                continue
            if held and batch.partition != pending[0].partition:
                yield _concatenate(pending)
                pending = []
                held = 0
            if held == 0 and batch.rows == batch_rows:
                yield batch
                continue
            start = 0
            while start < batch.rows:
                take = min(batch_rows - held, batch.rows - start)
                pending.append(batch.select(slice(start, start + take)))
                held += take
                start += take
                if held == batch_rows:
                    yield _concatenate(pending)
                    pending = []
                    held = 0
        if held:
            yield _concatenate(pending)
    finally:
        batches.close()


def _concatenate(parts: list[Batch]) -> Batch:
    """The rows of `parts`, which `rebatch` holds for one partition, as one batch of that partition."""
    if len(parts) == 1:
        return parts[0]
    return Batch({name: np.concatenate([part[name] for part in parts]) for name in parts[0]}, parts[0].partition)
