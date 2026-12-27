# Glossary

Each term the pages use, defined once; the linked page holds the details.

| Term | Meaning |
|---|---|
| access mode | How a task reads a resource, its `access`: `stream`, `random` (pulled), `lookup`, `table` or `attrs` ([library](library.md#resources-and-access-modes)). |
| bundle | A task's resources: a mapping of names to resources, driven by exactly one, streamed or pulled. |
| consumer | The project's object that writes a task's payload: `consume` and `finish`, and optionally `begin`, `end_partition` and `abort` ([library](library.md#the-consumer)). |
| driver | The one resource of a bundle that drives its task: streamed to the consumer (`stream`) or pulled by it (`random`). |
| fingerprint | The absolute path, size and modification time of each file a task reads where no upstream key covers it, hashed into the task's key. |
| graph | A project's tasks run by `run_graph`, each after the tasks whose targets it reads ([library](library.md#a-projects-task-graph)). |
| intermediate | Reading's output and Preprocessing's input: Parquet part files in DARE's own layout ([Reading](tasks/reading.md)). |
| key | The hash that names a target, `<root>/<task>/<key>`: the task's sections, its link and, for a resource whose `source` is relative to its upstream target, the upstream task ([library](library.md#keys)). |
| label | A partition's name, unique within its source; `FLAT_PARTITION` (`""`) for a flat source, whose one partition has no name. |
| link | The part of a key that stands for a task's inputs: the fingerprint, an upstream target's key, or several upstream targets' keys beside the other resources' fingerprint. |
| manifest | `manifest.json` beside every payload: the task, its key, sections, inputs, provenance, row counts and partitions ([library](library.md#manifests-across-versions)). |
| outcome | A task's result in a graph run: its status (`built`, `reused`, `failed` or `blocked`), its manifest and its exception. |
| overlay | A configuration file merged over the base file in order, mappings recursively, lists and scalars replaced. |
| partition | One entity of a source, of variable length, known by its label; a batch holds the rows of one ([partitions](partitions.md)). |
| report | `report.json`, beside the payload of a task with rules: rows in and out, drops and fills per rule, and the first rows of each. |
| resource | A dataset section read in one access mode: a named input of a task run through `run_task`. Its `source` may be relative to its upstream target ([library](library.md#a-source-relative-to-its-upstream-target)). |
| rule family | A registered kind of rule with its parameter model: DARE's `missing`, `range` and `ordering`, or a project's ([adding a rule family](adding-a-rule-family.md)). |
| rule set | The rules of one stream, bound to its contract and applied in list order, each to the rows the earlier ones kept. |
| section | A validated part of a configuration, a `Frozen` model such as a dataset, stream or project section; a task's key hashes its sections. |
| session | A reader's scope within one task run: its source listed once and its handles shared, all kept until it ends (retaining) or one partition's at a time (one pass) ([partitions](partitions.md#sessions)). |
| staging directory | A target's temporary sibling, `<target>.tmp-<pid>`, in which the payload is written and which one rename makes the target. |
| target | The directory a task publishes under its key: complete, or absent, never partial. |
| task | One step that reads its inputs and publishes one target: Reading, Preprocessing or a project's task. |
| upstream | A task whose target another task reads; given as `upstream`, that target's key becomes the reading task's link. |
| upstream keys | The keys of the upstream targets a task names by resource, recorded in its manifest's `upstream_keys`. |
| upstream tasks | The task of each upstream target a task run through `run_task` reads, by the resource read from it, recorded in its manifest's `upstream_tasks`; it enters the key only for a resource whose `source` is relative to that target. |
| workflow | DARE's own configuration and its two tasks, Reading and Preprocessing, run as a Luigi DAG by `run_workflow`. |
