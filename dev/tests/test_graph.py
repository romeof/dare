"""The task-graph runner over stub tasks: upstream first, each task given the targets it reads; a failure carried past
the tasks not reading it, its readers blocked, one `GraphError` after the last task that could run; that error's
pickle round trip; the summary lines and their logger; the refusals before any call; and an interrupt or an error
raised while a failure is caught, which propagates with the failures carried so far as notes."""

import dataclasses
import logging
import pickle
from collections.abc import Callable, Mapping
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any

import pytest
from stations import write_source
from test_api import workflow

from dare import GraphError, Manifest, Outcome, Status, Task, run_graph, run_workflow

NAME = "tests.graph"  # the logger the cases hand `run_graph`


class Broken(Exception):
    pass


class Fragile(Exception):
    """An exception whose message raises once `broken` is set."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.broken = False

    def __str__(self) -> str:
        if self.broken:
            raise RuntimeError("the message cannot be read")
        return super().__str__()


class FilterFailure(Exception):
    pass


class Calls:
    """The stub tasks of one graph and the calls `run_graph` made to them: each task's name in call order (`log`), and
    the targets each was given."""

    def __init__(self) -> None:
        self.log: list[str] = []
        self.given: dict[str, dict[str, Path]] = {}

    def task(
        self,
        name: str,
        *reads: str,
        error: BaseException | None = None,
        result: Callable[[str], object] | None = None,
    ) -> Task:
        """A task reading `reads` whose call is recorded, then raises `error` when given, else returns `result(name)`,
        by default a manifest of its own, built."""

        def run(targets: Mapping[str, Path]) -> Any:
            self.log.append(name)
            self.given[name] = dict(targets)
            if error is not None:
                raise error
            return manifest(name) if result is None else result(name)

        return Task(name, run, reads)


def manifest(name: str, built: bool = True) -> Manifest:
    """A manifest of the task `name`, built or reused, its output a path of its own."""
    return Manifest(
        task=name,
        key=f"{name}-key",
        upstream_key=None,
        output=f"/synthetic/{name}",
        sections={},
        section_hashes={},
        inputs=[],
        git=None,
        python="3.13",
        versions={},
        rows_in=2,
        rows_out=1,
        started_at="",
        finished_at="",
        wall_s=0.25,
        built=built,
    )


def reused(name: str) -> Manifest:
    return manifest(name, built=False)


def line(name: str, error: BaseException) -> str:
    """A failed task's line, as the runner builds it: the task's name, the error's class and its message."""
    return f"{name}: {type(error).__name__}: {error}"


def records(caplog: pytest.LogCaptureFixture, level: int | None = None) -> list[str]:
    """The messages of the records `logger` emitted, at `level` when given, in order."""
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == NAME and (level is None or record.levelno == level)
    ]


def dropping(level: int, start: str) -> Callable[[logging.LogRecord], bool]:
    """A filter dropping the record at `level` whose message begins with `start`, passing every other."""
    return lambda record: not (record.levelno == level and record.getMessage().startswith(start))


def raising(level: int, start: str, error: Exception) -> Callable[[logging.LogRecord], bool]:
    """A filter raising `error` on the record at `level` whose message begins with `start`, passing every other."""

    def check(record: logging.LogRecord) -> bool:
        if record.levelno == level and record.getMessage().startswith(start):
            raise error
        return True

    return check


def test_tasks_run_upstream_first_each_given_the_targets_it_reads(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger=NAME)
    calls = Calls()
    outcomes = run_graph([calls.task("B", "A"), calls.task("A"), calls.task("C", "B")], logging.getLogger(NAME))
    assert calls.log == ["A", "B", "C"]  # neither the declaration order nor its reverse
    assert calls.given == {"A": {}, "B": {"A": Path("/synthetic/A")}, "C": {"B": Path("/synthetic/B")}}
    assert outcomes == {name: Outcome(Status.BUILT, manifest(name), None) for name in ("A", "B", "C")}


def test_a_run_without_failure_reports_each_task_built_or_reused(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger=NAME)
    calls = Calls()
    outcomes = run_graph([calls.task("A"), calls.task("B", "A", result=reused)], logging.getLogger(NAME))
    assert outcomes == {"A": Outcome(Status.BUILT, manifest("A"), None), "B": Outcome(Status.REUSED, reused("B"), None)}
    lines = records(caplog, logging.INFO)
    assert [" ".join(found.split()[:2]) for found in lines] == ["A built:", "B reused:"]
    assert lines[0] == "A built: 0.250 s, 2 -> 1 rows, /synthetic/A"


def test_the_default_logger_is_the_runners_own(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="dare.graph")
    run_graph([Calls().task("A")])
    assert [record.getMessage() for record in caplog.records if record.name == "dare.graph"] == [
        "A built: 0.250 s, 2 -> 1 rows, /synthetic/A"
    ]


@pytest.mark.parametrize("records_of_f", ["emitted", "critical", "filtered"])
def test_a_failure_is_carried_past_the_tasks_not_reading_it(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch, records_of_f: str
) -> None:
    logger = logging.getLogger(NAME)
    caplog.set_level(logging.CRITICAL if records_of_f == "critical" else logging.INFO, logger=NAME)
    if records_of_f == "filtered":
        monkeypatch.setattr(logger, "filters", [dropping(logging.ERROR, "F:")])
    calls = Calls()
    error = Broken("F broke")
    tasks = [
        calls.task("F", error=error),
        calls.task("S"),
        calls.task("B", "S"),
        calls.task("R", "F"),
        calls.task("Q", "R"),
    ]
    with pytest.raises(GraphError) as caught:
        run_graph(tasks, logger)
    assert calls.log == ["F", "S", "B"]
    assert not hasattr(caught.value, "__notes__")
    assert caught.value.outcomes == {
        "F": Outcome(Status.FAILED, None, error),
        "S": Outcome(Status.BUILT, manifest("S"), None),
        "R": Outcome(Status.BLOCKED, None, None),
        "B": Outcome(Status.BUILT, manifest("B"), None),
        "Q": Outcome(Status.BLOCKED, None, None),
    }
    assert caught.value.__cause__ is error
    assert str(caught.value) == "F: Broken: F broke; blocked: R, Q"
    if records_of_f == "critical":
        assert records(caplog) == []
        return
    assert [found for found in records(caplog, logging.INFO) if "blocked" in found] == [
        "R blocked by F",
        "Q blocked by F",
    ]
    failed = [record for record in caplog.records if record.name == NAME and record.levelno == logging.ERROR]
    if records_of_f == "filtered":
        assert failed == []
        return
    assert [record.getMessage() for record in failed] == ["F: Broken: F broke"]
    assert failed[0].exc_info is not None
    assert failed[0].exc_info[1] is error  # logged with its traceback, where caught


@pytest.mark.parametrize(("whose", "log"), [("B", ["F", "S", "B"]), ("R", ["F", "S"])])
def test_a_summary_line_that_fails_propagates_with_the_carried_failures(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch, whose: str, log: list[str]
) -> None:
    """A filter raising on `B`'s summary line or on `R`'s blocked line: neither task is failed, and the run stops."""
    logger = logging.getLogger(NAME)
    caplog.set_level(logging.INFO, logger=NAME)
    refusal = FilterFailure(f"{whose}'s line is refused")
    monkeypatch.setattr(logger, "filters", [raising(logging.INFO, f"{whose} ", refusal)])
    calls = Calls()
    tasks = [
        calls.task("F", error=Broken("F broke")),
        calls.task("S"),
        calls.task("B", "S"),
        calls.task("R", "F"),
        calls.task("Q", "R"),
    ]
    with pytest.raises(FilterFailure) as caught:
        run_graph(tasks, logger)
    assert caught.value is refusal
    assert caught.value.__notes__ == ["F: Broken: F broke"]
    assert calls.log == log
    assert records(caplog, logging.ERROR) == ["F: Broken: F broke"]


def test_failures_are_named_in_run_order_each_once(caplog: pytest.LogCaptureFixture) -> None:
    """Names sorting, and tasks declared, against their run order, `X, Z, A, Y, U, W, V, N, P`."""
    caplog.set_level(logging.INFO, logger=NAME)
    calls = Calls()
    late, early = Broken("A broke"), Broken("Z broke")
    tasks = [
        calls.task("A", "X", error=late),
        calls.task("X"),
        calls.task("Z", error=early),
        calls.task("Y", "A", "Z"),
        calls.task("W", "A", "Y"),
        calls.task("V", "Y"),
        calls.task("U", "A"),
        calls.task("N", "U"),
        calls.task("P", "N"),
    ]
    with pytest.raises(GraphError) as caught:
        run_graph(tasks, logging.getLogger(NAME))
    assert calls.log == ["X", "Z", "A"]
    assert caught.value.__cause__ is early
    assert str(caught.value) == "Z: Broken: Z broke; A: Broken: A broke; blocked: Y, U, W, V, N, P"
    found = [(record.levelno, record.getMessage()) for record in caplog.records if record.name == NAME]
    assert [(level, message.split()[0].rstrip(":")) for level, message in found] == [
        (logging.INFO, "X"),
        (logging.ERROR, "Z"),
        (logging.ERROR, "A"),
        *((logging.INFO, name) for name in ("Y", "U", "W", "V", "N", "P")),
    ]
    assert [message for _, message in found[3:]] == [
        "Y blocked by Z, A",
        "U blocked by A",
        "W blocked by Z, A",
        "V blocked by Z, A",
        "N blocked by A",
        "P blocked by A",
    ]


@pytest.mark.parametrize("records_of_f1", ["emitted", "critical", "filtered"])
@pytest.mark.parametrize("kind", [KeyboardInterrupt, SystemExit])
def test_an_interrupt_propagates_with_the_carried_failures_as_notes(
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
    kind: type[BaseException],
    records_of_f1: str,
) -> None:
    logger = logging.getLogger(NAME)
    caplog.set_level(logging.CRITICAL if records_of_f1 == "critical" else logging.INFO, logger=NAME)
    if records_of_f1 == "filtered":
        monkeypatch.setattr(logger, "filters", [dropping(logging.ERROR, "F1:")])
    first, second = Fragile("F1 broke"), Broken("F2 broke")
    lines = [line("F1", first), line("F2", second)]  # before `K` breaks the first one's message
    interrupt = kind("stopped")

    def break_then_stop(name: str) -> object:
        first.broken = True
        raise interrupt

    calls = Calls()
    tasks = [
        calls.task("F1", error=first),
        calls.task("F2", error=second),
        calls.task("S"),
        calls.task("K", "S", result=break_then_stop),
        calls.task("T", "S"),
        calls.task("E", "T"),
    ]
    with pytest.raises(kind) as caught:
        run_graph(tasks, logger)
    assert caught.value is interrupt
    assert caught.value.__notes__ == lines
    assert calls.log == ["F1", "F2", "S", "K"]
    emitted = {"emitted": lines, "critical": [], "filtered": lines[1:]}[records_of_f1]
    assert records(caplog, logging.ERROR) == emitted


@pytest.mark.parametrize("breaking", ["message", "filter"])
def test_an_error_raised_while_a_failure_is_caught_propagates(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch, breaking: str
) -> None:
    """`G`'s message raising, or a filter raising on `G`'s ERROR record: that error propagates from `G`'s exception,
    which no line names."""
    logger = logging.getLogger(NAME)
    caplog.set_level(logging.INFO, logger=NAME)
    refusal = FilterFailure("G's record is refused")
    if breaking == "filter":
        monkeypatch.setattr(logger, "filters", [raising(logging.ERROR, "G:", refusal)])
    failure = Fragile("G broke")
    failure.broken = breaking == "message"
    calls = Calls()
    tasks = [
        calls.task("F", error=Broken("F broke")),
        calls.task("X"),
        calls.task("M", "X"),
        calls.task("G", "X", error=failure),
        calls.task("S", "M"),
    ]
    with pytest.raises(RuntimeError if breaking == "message" else FilterFailure) as caught:
        run_graph(tasks, logger)
    if breaking == "filter":
        assert caught.value is refusal
    assert caught.value.__context__ is failure
    assert caught.value.__notes__ == ["F: Broken: F broke"]
    assert calls.log == ["F", "X", "M", "G"]
    assert records(caplog, logging.ERROR) == ["F: Broken: F broke"]


def test_a_call_returning_no_manifest_fails_its_task(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger=NAME)
    nothing: Any = None
    calls = Calls()
    tasks = [
        calls.task("none", result=lambda name: None),
        calls.task("flag", result=lambda name: SimpleNamespace(built=True)),
        calls.task("pathless", result=lambda name: dataclasses.replace(manifest(name), output=nothing)),
        calls.task("reader", "pathless"),
        calls.task("other"),
    ]
    with pytest.raises(GraphError) as caught:
        run_graph(tasks, logging.getLogger(NAME))
    outcomes = caught.value.outcomes
    assert {name: outcome.status for name, outcome in outcomes.items()} == {
        "none": Status.FAILED,
        "flag": Status.FAILED,
        "pathless": Status.FAILED,
        "other": Status.BUILT,
        "reader": Status.BLOCKED,
    }
    assert [type(outcomes[name].error) for name in ("none", "flag", "pathless")] == [
        AttributeError,
        AttributeError,
        TypeError,
    ]
    assert calls.log == ["none", "flag", "pathless", "other"]


def test_the_error_survives_a_pickle_round_trip() -> None:
    """A failed task, its error of a module-level class (pickle finds a class by name), a built, a reused and a blocked
    one: the copy has the same message and, task by task in run order, the same status, manifest, and error class and
    message, `None` where the task has none."""
    calls = Calls()
    tasks = [
        calls.task("F", error=Broken("F broke")),
        calls.task("S"),
        calls.task("U", result=reused),
        calls.task("R", "F"),
    ]
    with pytest.raises(GraphError) as caught:
        run_graph(tasks, logging.getLogger(NAME))
    error = caught.value
    assert {outcome.status for outcome in error.outcomes.values()} == set(Status)
    restored = pickle.loads(pickle.dumps(error))
    assert isinstance(restored, GraphError)
    assert str(restored) == str(error) == "F: Broken: F broke; blocked: R"
    assert list(restored.outcomes) == list(error.outcomes)
    for name, outcome in error.outcomes.items():
        kept = restored.outcomes[name]
        assert (kept.status, kept.manifest) == (outcome.status, outcome.manifest)
        assert (type(kept.error), str(kept.error)) == (type(outcome.error), str(outcome.error))


def test_the_error_copies_the_mapping_it_is_given() -> None:
    """A read-only view, which pickle refuses, as the outcomes: the error holds a dict of its own, in its `args` too,
    so it survives the round trip and a later change of the caller's mapping does not reach it."""
    given = {"F": Outcome(Status.FAILED, None, Broken("F broke"))}
    error = GraphError("F: Broken: F broke", MappingProxyType(given))
    given["S"] = Outcome(Status.BLOCKED, None, None)
    assert type(error.outcomes) is dict
    assert error.args[1] is error.outcomes
    assert list(error.outcomes) == ["F"]
    restored = pickle.loads(pickle.dumps(error))
    assert str(restored) == "F: Broken: F broke"
    assert list(restored.outcomes) == ["F"]
    assert restored.outcomes["F"].status is Status.FAILED


@pytest.mark.parametrize(
    ("declared", "message"),
    [
        ([("A", ()), ("A", ())], "task 'A' is declared twice"),
        ([("A", ("Z",))], "task 'A' reads 'Z', which no task of the graph is"),
        ([("A", ("B",)), ("B", ("A",))], "the tasks read each other in a cycle: "),
    ],
)
def test_a_malformed_graph_is_refused_before_any_call(
    declared: list[tuple[str, tuple[str, ...]]], message: str
) -> None:
    calls = Calls()
    with pytest.raises(ValueError, match=message):
        run_graph([calls.task(name, *reads) for name, reads in declared])
    assert calls.log == []


def test_a_skipped_workflow_task_names_its_target_where_it_is_now(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=NAME)
    source = write_source(tmp_path / "source", {"s1": 5, "s2": 3})
    assert run_workflow(workflow(source, tmp_path / "out"), logger=logging.getLogger(NAME)) == 0
    moved = (tmp_path / "out").rename(tmp_path / "moved")
    caplog.clear()
    assert run_workflow(workflow(source, moved), logger=logging.getLogger(NAME)) == 0
    lines = records(caplog, logging.INFO)
    assert [" ".join(found.split()[:2]) for found in lines] == ["Reading skipped:", "Preprocessing skipped:"]
    for found, family in zip(lines, ("reading", "preprocessing"), strict=True):
        (target,) = (moved / family).iterdir()
        assert found.endswith(f", {target.resolve()}")
