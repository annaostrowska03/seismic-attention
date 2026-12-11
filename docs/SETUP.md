# Docker stack setup guide

One `docker compose` stack that every team member runs locally: Kafka, HDFS, Hive, Spark, NiFi and PostgreSQL.
Works on macOS (Intel and Apple Silicon), Windows (Docker Desktop, WSL2 backend) and Linux.

## Requirements

- Docker Desktop 4.30+ (or Docker Engine + Compose v2). Check: `docker compose version`
- Docker Desktop memory: **10 GB recommended** (Settings -> Resources). 8 GB is enough if you start only a subset (see below).
- About 15 GB of free disk space. The first `docker compose up` builds two images and downloads about 5 GB.
- Python 3.11+ on the host, for the scripts in `scripts/` and the tests (`pip install -r requirements.txt`).
  The Spark containers have their own Python 3.8, see [Python versions](#python-versions).

## Start

```bash
git clone <repo-url> && cd seismic-attention
docker compose up -d --build
```

The first start takes several minutes (Hadoop download, Hive metastore schema init). Watch progress with:

```bash
docker compose ps
docker compose logs -f hive-metastore
```

Containers `kafka-init` and `hdfs-init` exit with status `Exited (0)` after creating Kafka topics and HDFS directories. This is expected.

Verify everything:

```bash
python scripts/smoke_test.py
```

No `.env` file is needed. If a port is already used on your machine, copy `.env.example` to `.env` and change it.

## Services and addresses

| Service | From the host | From other containers |
|---|---|---|
| NiFi UI | http://localhost:8080/nifi (no login) | `nifi:8080` |
| Kafka | `localhost:29092` | `kafka:9092` |
| HDFS NameNode UI | http://localhost:9870 | `hdfs://namenode:9000` |
| Hive Metastore | `localhost:9083` | `thrift://hive-metastore:9083` |
| HiveServer2 (JDBC) | `jdbc:hive2://localhost:10000/` , UI http://localhost:10002 | `hiveserver2:10000` |
| Spark master UI | http://localhost:8090 | `spark://spark-master:7077` |
| Spark worker UI | http://localhost:8091 | |
| PostgreSQL | `localhost:5432`, db `seismic`, user/password `seismic` | `postgres:5432` |

Local-development credentials only; nothing here is meant to be exposed to the internet.

Kafka topics created automatically: `usgs`, `bsky`, `gdelt`.
HDFS layout created automatically: `/raw/{usgs,bsky,gdelt,gdelt_files}`, `/history`, `/checkpoints`, `/tmp/hive`, `/user/hive/warehouse`
(what goes where: [hdfs_layout.md](hdfs_layout.md)).

## Starting only what you need

Dependencies are started automatically.

```bash
docker compose up -d kafka kafka-init                 # Kafka only
docker compose up -d datanode hdfs-init               # HDFS only
docker compose up -d nifi                             # NiFi + Kafka + HDFS
docker compose up -d spark-worker                     # Spark + HDFS
docker compose up -d hiveserver2                      # Hive + PostgreSQL + HDFS
```

## Everyday commands

```bash
docker compose ps                    # status and health
docker compose logs -f <service>     # logs
docker compose stop                  # stop, keep data
docker compose start                 # start again
docker compose down                  # remove containers, keep data (volumes)
docker compose down -v               # remove containers AND all data (clean reset)
docker compose restart <service>
```

## Working with the stack

**Kafka**

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic usgs --from-beginning
```

**HDFS**

```bash
docker compose exec namenode hdfs dfs -ls /raw
docker compose exec namenode hdfs dfs -put /some/file /raw/usgs/   # file must exist inside the container
```

Use the NameNode UI for browsing only; downloading files through it from the host does not work because DataNode addresses are internal to Docker.

**Hive**

```bash
docker compose exec hiveserver2 beeline -u jdbc:hive2://localhost:10000/
```

**Spark** - project code (`src/`) and `scripts/` are mounted at `/opt/app/src` and `/opt/app/scripts`, `data/` at `/opt/app/data`. Defaults (master, HDFS, Hive catalog, Kafka connector) are set in `conf/spark/spark-defaults.conf`.

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/app/scripts/<job>.py
docker compose exec spark-master /opt/spark/bin/pyspark          # interactive shell
```

The Spark containers run Python 3.8, so code used by Spark jobs must not use newer syntax (see below).

**PostgreSQL**

PostgreSQL is only the database of the Hive metastore (database `metastore`, table definitions). It holds no
project data; the serving layer is planned in Apache Cassandra (MS3).

```bash
docker compose exec postgres psql -U seismic -d metastore    # tables of the Hive metastore
```

**NiFi -> Kafka / HDFS**

- Kafka processors: bootstrap servers `kafka:9092`.
- PutHDFS processor: Hadoop Configuration Resources `/opt/nifi/hadoop-conf/core-site.xml,/opt/nifi/hadoop-conf/hdfs-site.xml`, directory `/raw/<source>/date=YYYY-MM-DD`, e.g. `/raw/usgs/date=${now():format('yyyy-MM-dd', 'UTC')}` (team convention, see [hdfs_layout.md](hdfs_layout.md)).
- Flows live in a Docker volume and are not shared via Git. After finishing a flow, right-click the process group -> **Download flow definition** and commit the JSON to `nifi/flows/`; teammates import it with **Upload process group** on the canvas.

## Python versions

| Where | Python | Used for |
|---|---|---|
| Host (your laptop), GitHub Actions | 3.11+ | backfill and helper scripts in `scripts/`, `pytest` |
| Spark containers (`apache/spark:3.5.3-python3`) | 3.8.10 | Spark jobs (`spark-submit`) |
| Airflow image (`seismic-airflow:2.10.5`, built on the Spark image) | 3.8.10 | replay (DAG tasks, the stream's driver, the models), `python scripts/run_spark_tests.py` (service `spark-tests`), GitHub Actions job `pytest-python38` |

The Spark image is the official Apache image and ships Python 3.8; Spark 3.5 supports it. We keep it instead of
building our own image with a newer Python, because the pipeline was run and checked on this image. Therefore
everything that runs inside Spark (`src/seismic_attention/` and the `spark_*.py`, `load_history.py`,
`eda_history.py`, `verify_history.py` and `compare_stream_batch.py` scripts) must stay Python 3.8 compatible:
no `match`, no `X | Y` type unions, no `list[str]` annotations without `from __future__ import annotations`.
`python scripts/run_spark_tests.py` runs the whole test suite with this Python 3.8, so such a mistake shows up
there; GitHub Actions runs it on Python 3.8 too (job `pytest-python38`).

**Library versions.** `requirements.txt` (host, CI on 3.11) is not pinned, so it installs on Python 3.11 and
3.12. The Airflow image has the libraries of the models pinned to the newest versions that still support
Python 3.8, in [docker/airflow/requirements.txt](../docker/airflow/requirements.txt): numpy 1.24.4, pandas
2.0.3, river 0.19.0, lightgbm 4.6.0, scikit-learn 1.3.2, cassandra-driver 3.29.2. They are not in
`requirements.txt`, because river 0.19.0 and numpy 1.24.4 have no wheels for Python 3.12. So the host has newer
versions than the cluster: a model must work with the pinned ones, which the tests above check
([replay.md](replay.md), section 4). The Spark workers themselves have no numpy: Python code that needs it
runs only on the driver (the Airflow container).

## Troubleshooting

| Problem | Fix |
|---|---|
| Containers killed / restarting, `Exited (137)` | Out of memory. Increase Docker Desktop memory or start a subset of services. |
| `port is already allocated` | Change the port in `.env` (see `.env.example`). |
| `hive-metastore` unhealthy after first start | `docker compose logs hive-metastore`. If the PostgreSQL volume was created before `docker/postgres/init.sql` existed, run `docker compose down -v` and start again. |
| Hadoop image build fails on download | Check the network / VPN and retry `docker compose build namenode`. |
| Spark job hangs on "Initial job has not accepted any resources" | Worker is not running or has too little memory: `docker compose ps spark-worker`, lower `spark.executor.memory`. |
| First Spark job is slow | It downloads the Kafka connector once into the `spark_ivy` volume. |
| NiFi UI not available yet | NiFi needs 1-2 minutes to start: `docker compose logs -f nifi`. |
| Want a completely clean environment | `docker compose down -v` then `docker compose up -d --build`. |

## Files

| Path | Purpose |
|---|---|
| `docker-compose.yml` | Whole stack |
| `docker/hadoop/Dockerfile` | HDFS image built from the official Hadoop tarball (works on ARM and x86) |
| `docker/hive/` | Hive image with PostgreSQL driver, `hive-site.xml` |
| `docker/postgres/init.sql` | Creates the Hive metastore database |
| `conf/hadoop/` | `core-site.xml`, `hdfs-site.xml` shared by HDFS and NiFi |
| `conf/spark/spark-defaults.conf` | Spark defaults |
| `scripts/smoke_test.py` | Health check of all services |
| `scripts/run_spark_tests.py` | Runs all tests in a one-off container of the service `spark-tests` (Airflow image: Spark, Java, Python 3.8, the models' libraries) |
| `docker/airflow/` | Airflow image for the replay and the tests; `requirements.txt` there = pinned libraries of the models |
