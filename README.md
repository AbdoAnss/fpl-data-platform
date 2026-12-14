# Fantasy Premier League Data Platform

Suppose you want to know when a player's price rose. The FPL API can give you
their current price. To measure the change yourself, you need at least two
observations, each with a timestamp. This project collects those observations
and turns them into data you can query and rebuild.

[Open the interactive dashboard demo](https://abdoanss.github.io/projects/fpl-data-platform).
The public demo uses a dated snapshot from the Databricks warehouse.

```mermaid
flowchart LR
    API[FPL API] --> Go[Go collector]
    Go --> Bronze[(Bronze on SeaweedFS)]
    Bronze --> Spark[PySpark]
    Spark --> Silver[(Silver Delta table)]
    Silver --> SQL[Price-change SQL]
    Airflow -. schedules .-> Go
    Bronze --> Volume[(Databricks volume)]
    Volume --> Cloud[Databricks player job]
    Airflow -. uploads and submits .-> Cloud
```

## Follow one observation through the system

1. **Capture it.** The Go CLI calls the FPL API through the existing SDK and
   saves the original response in SeaweedFS. This is **Bronze**, the record of
   what we received at the time. One bootstrap response includes players,
   teams, and gameweeks.
2. **Repeat on a schedule.** Airflow runs the Go CLI each hour. It gives
   bootstrap and fixtures the same intended collection time, called a
   **slot**. Each task can retry independently.
3. **Turn it into rows.** Spark reads the stored bootstrap responses and
   produces one row per player, season, and slot. This is **Silver**, where
   we convert values such as a raw cost of `142` into `£14.2m` and enforce
   the meaning of a row.
4. **Ask a question.** The dbt price mart compares each player's last price
   observation of the day with their previous observed day. This is **Gold**,
   where the rows are shaped for a specific analytical question.

## Run one capture

Run the commands from the repository root with Go 1.26+, Docker Compose,
Make, and uv. The project pins Python 3.12 and uv installs the dependencies
from `uv.lock`.

```bash
make up
make ingest
make inspect
```

`make up` starts an S3-compatible object store at `127.0.0.1:8333` with a bucket
named `fpl-data`. `make ingest` builds the Go CLI and collects bootstrap and
fixtures for the current UTC hour. `make inspect` lists the object keys.
To inspect a particular object, copy one of those keys.

```bash
make inspect KEY=bronze/bootstrap-static/season=2026-27/date=2026-12-13/17-00-00.json
```

## Start hourly collection

```bash
make airflow-up
```

Open <http://localhost:8080>. On a fresh installation, unpause
`fpl_hourly_ingestion` in the UI. Airflow standalone puts the login
instructions in its startup logs. To check a retry, compare the slot and
object key in both attempts of the same task.

`fpl_hourly_player_performances` collects up to 80 player histories at
minute 15 of each UTC hour. It starts with players with no saved history,
then refreshes the oldest captures. Unpause it to begin collection.
To replay a saved plan, trigger a run with its original UTC `slot` in
the run configuration.

## Build and query Silver

With Java 17 or 21 available, choose a UTC date with bootstrap objects from
`make inspect`. The first run installs the optional Spark dependencies with
uv and downloads the Delta JARs from Maven Central.
[Spark prerequisites](https://spark.apache.org/docs/4.1.0/)

```bash
make silver DATE=2026-12-13
make silver-query
make silver-fixtures DATE=2026-12-13
```

The [player table](spark/player_snapshot_table.py) stores a row per
season, player, and slot. The [fixture table](spark/fixture_table.py)
keeps the latest observed state per season and fixture.

Capture a player's history and build fixture-level rows on demand.

```bash
make ingest-player-history PLAYER_ID=12
make silver-performances
```

This writes `.local/silver/silver_player_performances` with one row per
season, player, and fixture. The
[goals-versus-xG model](dbt/models/marts/mart_player_goals_vs_xg.sql)
shows how to aggregate these rows by player.

For a small batch, `make ingest-player-histories SLOT=2026-12-14T13:00:00Z`
uses the saved bootstrap at that slot to select 20 players. Use a slot
you've already captured. Reuse the same slot and limit to resume a failed
capture from its existing Bronze objects.

Docker runs the services that stay up between jobs. The Airflow image
builds a copy of the same Go CLI that `make ingest` runs from your terminal.
uv manages the local Python dependencies for inspection and Spark, and
the [Makefile](Makefile) shows the commands that tie those pieces together.

Bronze objects and Airflow state live in separate Docker volumes. The local
Delta table lives under `.local/silver/silver_player_snapshots`. `make down`
stops the containers while keeping the volumes. Silver runs on demand while
Airflow collects Bronze in the background.

## Run Silver on Databricks

The [Databricks bundle](databricks.yml) defines three serverless Spark jobs
and a managed Unity Catalog volume. `make databricks-export` freezes a
Bronze batch and its local Silver result for a reproducible comparison.
The [Airflow handoff](airflow/dags/databricks_handoff.py) sends each saved
slot to the matching job and waits for its Delta merge.

Configure the Airflow connection `fpl_databricks` with your workspace URL,
OAuth client ID in Login, and client secret in Password. Add
`auth_type: oauth-m2m` to the connection's Extra JSON along with `job_id`,
`fixture_job_id`, `performance_job_id`, and `volume`. Use a service
principal with access to the three jobs and the volume, and scope its
credential to `files` and `jobs`.

## Build Gold models with dbt

`make dbt` checks the SQL warehouse connection. Place the local profile at
`.local/dbt/profiles.yml` using [the example](dbt/profiles.example.yml).
The command uses the `fpl-learning` Databricks CLI login for the session.
Silver sources are declared in [sources.yml](dbt/models/sources.yml), and
the local dbt profile targets `workspace.fpl_gold`.

```bash
make dbt DBT_ARGS='build --select mart_player_price_changes'
make dbt DBT_ARGS='build --select +mart_player_goals_vs_xg'
```

The [goals-versus-xG model](dbt/models/marts/mart_player_goals_vs_xg.sql)
sums captured appearances from the fixture fact and gets names from the
player dimension. Trace each total through the
[fixture-level fact](dbt/models/facts/fact_player_performance.sql).
The [dashboard definition](dashboards/fpl_player_watchlist.lvdash.json)
includes the Watchlist, Player detail, Compare players, and Coverage pages.

## Read the code in order

| Start here | Question to answer |
|---|---|
| [Go entry point](ingestion/cmd/fpl-ingest/main.go) | What makes two attempts the same capture? |
| [Hourly DAG](airflow/dags/fpl_hourly_ingestion.py) | What time should a task use when it retries in a different hour? |
| [Player transformation](spark/transformations/player_snapshots.py) | What would go wrong if we kept only one row per player? |
| [Price-change SQL](spark/queries/player_price_changes.sql) | Why does the query order by extraction time? |

Run `make test` for Go and the uv lockfile, `make test-airflow` for the DAG,
and `make test-silver` for the Spark transformations and Delta writes.
