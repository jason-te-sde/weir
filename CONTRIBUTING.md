# Contributing

## Setup

You need Docker, [uv](https://docs.astral.sh/uv/) and Python 3.12 or later.

```
uv sync --locked
scripts/preflight.sh
```

`preflight.sh` runs ruff, `ruff format --check`, mypy (strict), the version-pin check and the unit
tests. It needs no Docker. `scripts/preflight.sh --all` also runs everything the CI jobs run:
`--integration` (about 30 minutes), `--flaws`, `--clean-clone`. Stop the stack afterwards with
`docker compose down -v`; the machine in mind has 16 GB of memory and the stack needs several.

## How the code is organised

Read [docs/architecture.md](docs/architecture.md) first. Two rules are enforced by tests:

- `weir.core` imports only the standard library and itself. Business logic goes there, as pure
  functions, with the Flink code as a thin adapter.
- Version pins live in `docker/versions.env` only; `scripts/check_versions.py` checks them against
  the Dockerfiles, the compose file and the lockfile. `apache-flink` is installed only in the
  Flink image and `pyspark` only in the tools image.

## Changing behaviour

- Write the test first and watch it fail. A change to the semantics also changes
  [docs/semantics.md](docs/semantics.md), and a change that costs something gets a design record
  under `docs/design/`.
- The Flink job is compared with the pure reference byte for byte. If you change what the core
  emits, the reference and the job change together, and `scripts/preflight.sh --integration` shows
  whether they still agree.
- Re-run the crash test (`tests/integration/test_crash.py`) after any change to the job settings or
  after a Flink or PyFlink upgrade ([ADR 0010](docs/design/0010-python-timers-and-checkpoints.md)).
- A number in the documentation comes from a measurement in [docs/benchmarks.md](docs/benchmarks.md),
  with its machine and configuration. Do not add one that was not measured.

## Style

- Everything in the repository is English: code, comments, documentation, commit messages.
- Conventional commit subjects: `feat(core): ...`, `fix(flink): ...`, `test: ...`, `docs: ...`,
  `ci: ...`, `build: ...`.
- Library code never prints; the CLI does. Error messages name the offending value and the limit.
- Dependabot opens one grouped pull request a month; keep CI green so that it stays quiet.
