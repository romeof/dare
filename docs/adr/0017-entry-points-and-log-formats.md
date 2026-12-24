# ADR 0017: a project's entry point and registered log formats

Status: accepted

## Context

`cli.start` loaded DARE's own `Workflow` only, so a project's command line re-implemented the loading, the logging setup
and the error boundary that `pipeline.py` gets from `src/dare/cli.py`. The log format was one of two fixed names, `text`
and `json`.

## Decision

- **Two public modules.** `dare.__all__` gains the modules `cli` and `logconfig`, so a project writes
  `cli.add_arguments`, `cli.start`, `cli.exit_on_error`, `logconfig.setup` and `logconfig.register_format`: qualified
  names, none renamed.
- **`cli.start(args, Root)`.** It configures logging from the defaults first, so a configuration error has a handler,
  loads the project's root through `load_config`, then applies the root's one `LoggingSection`, found by type: a root
  without one keeps the defaults, and one with two is a `ValueError`. `cli.start(args)` still returns DARE's `Workflow`.
- **`cli.exit_on_error()`.** A `DareError` becomes one ERROR line and exit code 1, without a traceback; a graph's
  `GraphError` thus ends an entry point with one line naming the failed and the blocked tasks, after each failure's own
  ERROR record ([ADR 0014](0014-project-task-graph.md)).
- **Registered formats.** `logconfig.register_format(name, factory)` registers a factory of fresh formatters under the
  name a logging section's `format` selects; `text` and `json` are registered the same way, and a name registered
  already is a `ValueError`. A format exists once registered, so a project registers it when its module is imported,
  before the configuration naming it is loaded. `LoggingSection.format` is a string: an unknown name is a `ConfigError`
  at load, located in its file at its full path and naming the registered formats, and `logconfig.setup` refuses it
  before it touches a handler, so a section built in code leaves logging as it was.

## Consequences

- A project's entry point is an argument parser given `cli.add_arguments`, then `cli.start` and its tasks inside
  `cli.exit_on_error()`, as the third sample of [`docs/library.md`](../library.md) shows.
- `LoggingSection(format=LogFormat.JSON)` runs unchanged: the string field stores and dumps the member as `"json"`.
- No key moves: `LoggingSection` is hashed into none.
- Trade-off: the format registry is one per process, as the reader and rule-family registries are, so a name registered
  twice in one process is refused.

## Alternatives

- A formatter's import path in the configuration: loading a configuration would import code.
- A default model on one `start` signature: strict typing refuses `model: type[M] = Workflow` ("Incompatible default for
  parameter"), so two overloads type the two calls.
