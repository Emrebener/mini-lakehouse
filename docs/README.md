# Documents

Every document in the repository, what it covers, and who it is for.

| Document | What it covers | For |
|---|---|---|
| [README.md](../README.md) | What the project is and why; architecture at a glance; what Spark does here and what it does not; quick start; how one change travels to a mart; the access model; design decisions with their numbers; known limitations, with what frees storage and the state of `lakehouse` | Anyone opening the repository; the portfolio front page |
| [CLAUDE.md](../CLAUDE.md) | The hard rules, the commands, the repository map, which document to read for which task, and how to keep the docs true | Claude Code sessions; a quick reference for anyone changing the code |
| [architecture.md](architecture.md) | How the system works: services, access model, layers and tables, the sync step by step, how changes and deletions flow, Dagster wiring, the one-writer and one-DuckDB rules, compaction, what grows and what frees it, Spark's snapshot expiry and orphan removal, the climate job | Anyone who needs to understand or explain the system |
| [dbt.md](dbt.md) | The dbt project: how dbt is run and why, the configuration, every model and test, the watermark, difference and tombstone patterns, dbt-oss 2.0.11's quirks, checking that a build writes nothing | Anyone writing or changing a model |
| [operations.md](operations.md) | The runbook: setup, daily operation, loading and backfilling, second warehouses, compaction, snapshot expiry and orphan files, reclaiming dead folders, the vacuum, the climate job, full refresh, settings, queries for looking inside, troubleshooting, storage | Whoever runs the lakehouse |
| [development.md](development.md) | Working on the code: environment, the Spark image, code layout, the three test suites and the fixture, CI, lint, and recipes for common changes and upgrades, Spark and Iceberg included | Anyone changing the code |
| [measurements.md](measurements.md) | Every number measured on real data and on the test suites, with the machine, the commands and the date | Anyone quoting a number; the evidence behind the README |
| [postponed.md](postponed.md) | What the first version leaves out, what Spark has since settled, and what is known or was tried for each item | Anyone planning the next step |
| [Design spec](superpowers/specs/2026-11-30-mini-lakehouse-design.md) | Goals, alternatives, decisions, verified facts, and (section 17) every change made during the build, with ruling numbers | Anyone asking why; a record of the first version |
| [Implementation plan](superpowers/plans/2026-12-01-mini-lakehouse.md) | The task-by-task plan the build followed; where it differs from the code, spec section 17 says what changed | A record of how the first version was built |
| [Spark design spec](superpowers/specs/2026-12-05-spark-second-engine-design.md) | Spark as a second engine: purpose, alternatives, decisions, the spike's verified facts, and (section 19) every change made during the build | Anyone asking why Spark is here and how it was decided |
| [Spark implementation plan](superpowers/plans/2026-12-05-spark-second-engine.md) | The task-by-task plan for Spark; where it differs from the code, the Spark spec's section 19 says what changed | A record of how the Spark work was built |
| [EXERCISES.md](../EXERCISES.md) | Hands-on exercises on the finished lakehouse, each with a check | The owner's learning path |
