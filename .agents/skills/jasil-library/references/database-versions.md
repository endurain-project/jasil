# Supported database versions

The policy is `docs/api-stability.md#database-versions`; it wins on conflict.
In one line: JASIL supports what upstream supports, which is every supported PostgreSQL major version, every supported MySQL LTS release and every MariaDB LTS release still in community support.

## When to check

- A task touches a CI database job, a stated database minimum, or SQL or a migration that needs a server feature.
- A task asks which database versions are supported.
- Before dating a release in `CHANGELOG.md`.

If you find drift that the task did not ask you to fix, report it and propose the update; do not change CI or the stated minimums unasked.

## How to check

Compare today's date with upstream:

| Database | Source | Supported set |
| --- | --- | --- |
| PostgreSQL | https://www.postgresql.org/support/versioning/ | Every major marked supported |
| MySQL | https://endoflife.date/mysql | LTS releases whose end of life has not passed; never Innovation releases |
| MariaDB | https://endoflife.date/mariadb | LTS releases whose community support has not ended; never rolling releases |

Then confirm the official Docker image has a tag for each one: `postgres:<major>`, `mysql:<x.y>`, `mariadb:<x.y>`.

## What to update, in one change

1. The `postgres`, `mysql` and `mariadb` matrix lists in `.github/workflows/test-matrix-jasil.yml`.
2. When the oldest version changes, every stated minimum: find them with `rg -n "PostgreSQL 1[0-9]|MySQL [0-9]|MariaDB 1[0-9]" jasil docs tests`.
3. `CHANGELOG.md`, under Unreleased → Changed: the new minimum, the upstream end of life behind it and the versions CI now runs; per the policy it is not a breaking change.

Leave the version checks in `jasil/_core/dialects.py` alone: they protect servers older than the minimum and must never report a feature as available when it is not.

## Verify a version CI has never run

Start the server as the CI service does, on loopback only, and run the suite against it once it accepts
connections. The commands are chained so that a container left from an earlier run stops them; check that the
printed version is the one you mean to test.

```bash
uv sync --all-extras --group dev --group test-db
docker run -d --name jasil-db -p 127.0.0.1:5432:5432 -e POSTGRES_USER=jasil -e POSTGRES_PASSWORD=jasil -e POSTGRES_DB=jasil postgres:<major> &&
  for _ in $(seq 60); do docker exec jasil-db pg_isready -h 127.0.0.1 -U jasil -d jasil && break; sleep 1; done &&
  docker exec jasil-db psql -h 127.0.0.1 -U jasil -d jasil -Atc "SHOW server_version" &&
  JASIL_TEST_DATABASE_URL=postgresql+psycopg://jasil:jasil@localhost:5432/jasil uv run pytest
```

Remove the container afterwards with `docker rm -f jasil-db`.

For MySQL and MariaDB use `mysql+pymysql://` and the service settings from the workflow; MySQL also needs `SET PERSIST log_bin_trust_function_creators = 1` as root, as the workflow's MySQL job does.
