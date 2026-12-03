# Documents

Every document in the repository, what it covers, and who it is for.

| Document | What it covers | For |
|---|---|---|
| [README.md](../README.md) | What the project is and why; architecture at a glance; quick start; how one change travels to a mart; the access model; design decisions with their numbers; known limitations | Anyone opening the repository; the portfolio front page |
| [CLAUDE.md](../CLAUDE.md) | The hard rules, the commands, the repository map, which document to read for which task, and how to keep the docs true | Claude Code sessions; a quick reference for anyone changing the code |
| [architecture.md](architecture.md) | How the system works: services, access model, layers and tables, the sync step by step, how changes and deletions flow, Dagster wiring, the one-writer and one-DuckDB rules, compaction and storage growth | Anyone who needs to understand or explain the system |
| [dbt.md](dbt.md) | The dbt project: how dbt is run and why, the configuration, every model and test, the watermark, difference and tombstone patterns, dbt-oss 2.0.11's quirks, checking that a build writes nothing | Anyone writing or changing a model |
| [operations.md](operations.md) | The runbook: setup, daily operation, loading and backfilling, second warehouses, compaction, full refresh, settings, queries for looking inside, troubleshooting, storage | Whoever runs the lakehouse |
| [development.md](development.md) | Working on the code: environment, code layout, the test suites and fixture, CI, lint, and recipes for common changes and upgrades | Anyone changing the code |
| [measurements.md](measurements.md) | Every number measured on real data and on the test suites, with the machine, the commands and the date | Anyone quoting a number; the evidence behind the README |
| [postponed.md](postponed.md) | What the first version leaves out, and what is known or was tried for each item | Anyone planning the next step |
| [Design spec](superpowers/specs/2026-11-30-mini-lakehouse-design.md) | Goals, alternatives, decisions, verified facts, and (section 17) every change made during the build, with ruling numbers | Anyone asking why; a record of the first version |
| [Implementation plan](superpowers/plans/2026-12-01-mini-lakehouse.md) | The task-by-task plan the build followed; where it differs from the code, spec section 17 says what changed | A record of how the first version was built |
| [EXERCISES.md](../EXERCISES.md) | Hands-on exercises on the finished lakehouse, each with a check | The owner's learning path |
