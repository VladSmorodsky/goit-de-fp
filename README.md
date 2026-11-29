# goit-de-fp: Olympic athletes data pipelines

Final project of the GoIT Data Engineering course. It builds features for ML models (average height and weight of athletes per sport, medal, sex and country) in two ways:

- **Part 1, streaming:** Spark Structured Streaming reads competition results from Kafka, joins them with athlete bios from MySQL and streams the aggregates to a Kafka topic and a MySQL table.
- **Part 2, batch data lake:** three Spark jobs move the data through `landing → bronze → silver → gold`. An Airflow DAG runs them in sequence.

## Project structure

| Path | What it is |
|---|---|
| `part1/configs.py` | MySQL, Kafka and topic settings, read from `.env` |
| `part1/create_topics.py` | Creates the input and output Kafka topics |
| `part1/producer.py` | Copies `athlete_event_results` from MySQL to the input topic (run once) |
| `part1/streaming.py` | Streaming job: steps 1–6 of part 1 |
| `part2/landing_to_bronze.py` | Downloads the CSV files from the FTP server and saves them as parquet in `data/bronze` |
| `part2/bronze_to_silver.py` | Cleans text columns, parses height and weight, removes duplicates, saves to `data/silver` |
| `part2/silver_to_gold.py` | Joins the tables, computes the averages, saves to `data/gold/avg_stats` |
| `part2/project_solution.py` | Airflow DAG `vs_fp_batch_datalake` that runs the three jobs |
| `part2/airflow/Dockerfile` | Airflow 2.10.5 image with Java 17 and PySpark 4.3.0 |
| `docker-compose.yaml` | Local infrastructure; profile `part1` for Kafka and MySQL, profile `part2` for Airflow |
| `mysql-connector-j-8.0.32.jar` | JDBC driver for MySQL (part 1) |

Generated data (`data/`, `checkpoints/`, Airflow logs) is not committed.

## Requirements

- Docker Desktop. Run one part at a time: each part needs about 2–3 GB of Docker memory.
- [uv](https://docs.astral.sh/uv/) and Python 3.13.
- Java 17 or newer, to run the Spark jobs on the host.
- Access to the course MySQL server (host, login and password from the assignment).
- Internet access: Spark downloads the Kafka connector from Maven on the first run, and part 2 downloads the CSV files from `ftp.goit.study`.

## Setup

```bash
cp .env.example .env
uv sync
```

Fill in `.env`:

| Variable | Value |
|---|---|
| `MYSQL_JDBC_URL`, `MYSQL_USER`, `MYSQL_PASSWORD` | Course MySQL with the source tables (read only) |
| `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SECURITY_PROTOCOL` | Kafka; the defaults point to the local Docker Kafka |
| `OUTPUT_MYSQL_*` | Local Docker MySQL for the part 1 results; set your own passwords |

## Part 1: streaming pipeline

```
MySQL athlete_event_results ──producer.py──► Kafka VS_athlete_event_results
                                                       │ streaming.py
MySQL athlete_bio (height/weight filtered) ──► join by athlete_id
                                                       │ groupBy sport, medal, sex, country_noc
                                                       │ avg(height), avg(weight), timestamp
                                         foreachBatch ─┴─► Kafka VS_athlete_enriched_agg
                                                       └─► MySQL olympic_results.athlete_enriched_agg
```

1. Start Kafka, Kafka UI and MySQL:
   ```bash
   docker compose --profile part1 up -d --wait
   ```
2. Create the topics and fill the input topic (run the producer only once, a second run duplicates the messages):
   ```bash
   uv run python part1/create_topics.py
   uv run python part1/producer.py
   ```
3. Start the streaming job. It processes the whole topic in about 19 batches and then waits for new messages; stop it with `Ctrl+C`:
   ```bash
   uv run python part1/streaming.py
   ```
4. Stop the containers when done:
   ```bash
   docker compose --profile part1 stop
   ```

### Checking the result

- Kafka UI: http://localhost:8090, topic `VS_athlete_enriched_agg`.
- MySQL (the password is `OUTPUT_MYSQL_PASSWORD` from `.env`):
  ```bash
  docker exec -it goit-de-fp-mysql mysql -u fp_user -p olympic_results \
    -e "SELECT * FROM athlete_enriched_agg ORDER BY timestamp DESC LIMIT 10;"
  ```
- DBeaver: host `localhost`, port `3307`, database `olympic_results`, user `fp_user`. In **Driver properties** set `allowPublicKeyRetrieval=true`.

### Running again from scratch

`streaming.py` keeps its progress in `checkpoints/`. A second run continues where the first one stopped and does not recompute anything. To start over:

```bash
docker compose --profile part1 down   # removes the Kafka topics; MySQL data stays in its volume
rm -rf checkpoints                    # required whenever the topics are recreated
```

Then truncate `athlete_enriched_agg` (or use `down -v` to drop the MySQL volume too) and repeat steps 1–3.

## Part 2: batch data lake

```
ftp.goit.study ─► data/landing/*.csv ─► data/bronze/{table} ─► data/silver/{table} ─► data/gold/avg_stats
                 landing_to_bronze.py   bronze_to_silver.py    silver_to_gold.py
```

Tables: `athlete_bio` and `athlete_event_results`. Every job overwrites its output, so it is safe to run again.

### With Airflow

1. Build the image and start Airflow (the first build takes about 2 minutes):
   ```bash
   docker compose --profile part2 up -d --build --wait
   ```
2. Open http://localhost:8081 (login `airflow`, password `airflow`), unpause `vs_fp_batch_datalake` and click ▶ **Trigger DAG**.
   The same from the command line:
   ```bash
   docker compose exec airflow-scheduler airflow dags unpause vs_fp_batch_datalake
   docker compose exec airflow-scheduler airflow dags trigger vs_fp_batch_datalake
   ```
3. The three tasks run one after another, about 5 minutes in total. The output of `df.show()` for each step is in the task logs. The data appears in `data/` on the host.
4. Stop Airflow:
   ```bash
   docker compose --profile part2 down      # data/ stays; add -v to also drop the Airflow metadata DB
   ```

### Without Airflow

```bash
uv run python part2/landing_to_bronze.py
uv run python part2/bronze_to_silver.py
uv run python part2/silver_to_gold.py
```

### Data cleaning rules

- **CSV parsing:** quotes inside values are doubled (`""`), so the files are read with `escape='"'`.
- **Text cleaning:** every text column keeps only Latin letters, digits and `, . " '`, the same cleaning as in the course MySQL tables.
- **Height and weight:** parsed as numbers instead of being cleaned as text. A range like `62-69` becomes its midpoint (65.5). Other non-numeric values become `NULL` and are filtered out in `silver_to_gold.py`.
- **Duplicates:** fully identical rows are removed after cleaning.
- **Join and grouping:** `country_noc` is taken from `athlete_bio`; an empty `medal` becomes `No medal`.

## Ports

| Port | Service |
|---|---|
| 9092 | Kafka (part 1) |
| 8090 | Kafka UI (part 1) |
| 3307 | MySQL for part 1 results; change with `OUTPUT_MYSQL_PORT` if it is taken |
| 8081 | Airflow UI (part 2) |

## Notes

- **Part 1 weight outliers:** in the course MySQL table the weight ranges have already lost their dash (`62-69` is stored as `6269`), so part 1 cannot restore them and some groups get unrealistic average weights. Part 2 reads the original CSV and handles the ranges.
- **Masked paths in Airflow logs:** Airflow shows paths as `/opt/***/...`. It masks every occurrence of the word `airflow` because that word is also the local password.
- **Timestamps:** Airflow runs in UTC, so `timestamp` in `gold/avg_stats` is in UTC when the DAG produced it.
- **Sleeping Mac:** if the Mac goes to sleep, Docker pauses all containers and a running task simply takes longer. The log then shows `Heartbeat recovered after N seconds`. To keep the Mac awake during a run, start it with `caffeinate -i` or keep the laptop plugged in.
