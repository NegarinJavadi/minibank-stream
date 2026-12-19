# MiniBank Stream

MiniBank Stream is a local data platform for a fictional bank. It generates synthetic transactions, streams them through Kafka, and makes the results available in PostgreSQL and Elasticsearch. A separate worker detects high-frequency card activity and scores unusual amounts.

Portfolio project for **Negarin Javadi**. Codex generated the initial implementation from the MiniBank Streaming Labs capstone brief. The verification commands below give you results you can reproduce and discuss.

## Architecture

```mermaid
flowchart LR
    G["Python transaction generator"] --> R["Kafka · transactions"]
    R --> E["Python enricher"]
    E --> DLQ["Kafka · transactions.dlq"]
    E <--> ST["Kafka · revision state"]
    E --> K["Kafka · transactions.enriched"]
    PG[("PostgreSQL · accounts")] --> D["Debezium"]
    D --> C["Kafka · account changes"]
    C --> L["Python CDC loader"]
    L --> DW[("PostgreSQL · warehouse")]
    K --> W["Python warehouse loader"]
    W --> DW
    K --> S["Kafka Connect · Elasticsearch sink"]
    S --> ES[("Elasticsearch")]
    ES --> KB["Kibana"]
    K --> F["Python fraud detector"]
    F --> A["Kafka · alerts"]
    E & W & F & L -. metrics .-> P["Prometheus"]
    P --> V["Grafana"]
```

## 1. Run the core demo and see the results

Run this from `minibank-stream` to use the cached Kafka and PostgreSQL images and the local Python environment.

```bash
make demo-core && make results
```

The demo summary should show `"ok": true` and `"velocity_alerts": 1`. The results command shows the 10 most recent warehouse transactions and the five most recently published fraud alerts. Run `uv sync --locked` if you need to create the Python environment.

To browse the Kafka messages after the demo, run `make demo-ui`. Open [Kafka UI](http://127.0.0.1:8080), select **Topics**, choose a topic, and open **Messages**.

- `transactions.enriched` shows the processed transactions.
- `transactions.dlq` shows the malformed records and their source positions.
- `alerts` shows the fraud alert.

## 2. Run the full stack and check the connectors

Use Docker Engine or Docker Desktop with the Compose v2 plugin. Allow about 8 GB of available Docker memory. First startup downloads the remaining images and installs the Elasticsearch connector.

```bash
make up && make demo
```

One-shot services create the topics, apply the warehouse migration, and register the connectors. An initializer that exits with code 0 finished successfully. The full demo verifies the same 80-message pipeline and also checks that both Persian spellings find the transaction in Elasticsearch and that a source account update reaches PostgreSQL through Debezium. The `docker compose run … tools` examples below use the app image built by `make up`.

| Interface | Local address |
| --- | --- |
| Kafka UI | http://localhost:8080 |
| Grafana dashboard | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Elasticsearch | http://localhost:9200 |
| Kibana Discover | http://127.0.0.1:5601/app/discover |
| Debezium Connect | http://localhost:8083/connectors |
| Elasticsearch Connect | http://localhost:8084/connectors |

### Browse Elasticsearch in Kibana

```bash
make kibana
```

Open [Kibana Discover](http://127.0.0.1:5601/app/discover), select **MiniBank Transactions**, and choose **Last 7 days** in the time picker. The data view uses the `transactions.enriched` index and the `occurred_at` timestamp. Run `make demo` to send fresh transactions if the index is empty.

To inspect the warehouse:

```bash
docker compose exec warehouse-db psql -U minibank -d warehouse \
  -c 'SELECT status, category_source, count(*) FROM fact_transaction GROUP BY 1, 2 ORDER BY 1, 2;'
```

## 3. Generate and verify your own run

```bash
docker compose run --rm --no-deps tools generate \
  --run-id first-demo --count 10000 --rate 1000 \
  --duplicate-rate 0.02 --late-rate 0.05 --poison-rate 0.01 --burst-size 8
make verify RUN=first-demo
docker compose run --rm --no-deps tools alerts --run-id first-demo
```

Choose a fresh run ID each time. Run verification after consumers catch up. The alert worker buffers late events for up to 15 seconds of inactivity, so a burst can appear after the warehouse rows. Check consumer lag in Kafka UI or Grafana.

## 4. Replay, benchmark, and test drift

**Repair a poison record.** Open a message in `transactions.dlq` and copy the two numbers from `source_pos.partition` and `source_pos.offset`. Use the [synthetic transaction example](examples/replay-transaction.json) to practice, or edit a copy with your corrected values. Preserve the transaction ID for a correction and give a changed transaction a higher revision. If the original is unreadable, pick a fresh ID for the synthetic replacement.

```bash
read -r -p 'Enter the source partition and offset separated by a space ' replay_partition replay_offset
test -f examples/replay-transaction.json && docker compose run --rm --no-deps \
  -v "$PWD/examples/replay-transaction.json:/tmp/replay-transaction.json:ro" tools replay \
  --partition "$replay_partition" --offset "$replay_offset" --replacement /tmp/replay-transaction.json
```

**Check enricher restart.** Start a throttled generator run in one terminal. While it is still running, kill the enricher with `docker compose kill -s SIGKILL enricher`, then run `docker compose up -d enricher`. After the generator finishes and consumer lag returns to zero, run `make verify RUN=<run-id>`.

**Check warehouse replay.** Pause producers first so the checksum covers a stable set of facts. Stop the warehouse worker, reset only its consumer group, and restart it.

```bash
make checksum
docker compose stop warehouse
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --group minibank-warehouse \
  --topic transactions.enriched --reset-offsets --to-earliest --execute
docker compose up -d warehouse
```

After warehouse consumer lag returns to zero, run `make checksum` again. The fact count and checksum should match.

**Measure warehouse writes.** This compares individual insert statements with batches of up to 500 against an isolated temporary table using the warehouse upsert SQL.

```bash
make benchmark N=10000
docker compose run --rm --no-deps tools benchmark-enrichment --rows 10000
```

**Check the model.** The image trains a merchant-name classifier on 200 synthetic rows and evaluates it on the most recent 50. Known merchant category codes use rules first. The same artifact contains a fitted distribution of transaction amounts for the fraud score. The drift worker compares recent amount bands and category shares with the training baseline every 24 hours.

Run these two checks with the local Python environment:

```bash
.venv/bin/python -m minibank train --output artifacts/category-model.json
.venv/bin/python -m minibank drift --simulate-shift
```

With the full stack running, `make drift` checks recent warehouse rows.

The simulated shift should report drift. The model achieved a macro-F1 of 1.0 on the synthetic holdout. The holdout shares merchant aliases with the training set, so the score measures this demo dataset.

### Example local verification

One run against local Kafka 4.3.2 and PostgreSQL 17.10 produced 80 raw records, 60 distinct enriched revisions, 12 dead-letter entries, and 53 warehouse facts. The 10,000-row warehouse benchmark took 0.389 seconds for per-row upserts and 0.089 seconds for batches of 500 on the same machine. Model-backed enrichment had a p99 of about 13 µs over 10,000 synthetic events with the model already loaded. That measurement covers validation and enrichment in Python. Run the benchmarks locally to get numbers for your environment.

## 5. Develop and publish

```bash
uv sync --locked --extra dev
uv run ruff check .
uv run mypy src
uv run pytest -q
```

Set `MINIBANK_TEST_DSN=postgresql://minibank:minibank@127.0.0.1:5433/warehouse` to run the PostgreSQL tests against the local warehouse. Use `MINIBANK_TESTCONTAINERS=1` to run the same tests with a disposable PostgreSQL container. CI also starts and checks the full Compose stack.

Initialize Git from this project directory, create an empty GitHub repository called `minibank-stream`, and substitute your GitHub username.

```bash
git init -b main
git add .
git commit -m "Build MiniBank streaming capstone"
git remote add origin https://github.com/YOUR-USERNAME/minibank-stream.git
git push -u origin main
```

Keep your README examples and portfolio description aligned with the parts you ran, modified, and can explain. [Design decisions and limitations](docs/decisions.md)

Stop all services with `make down`. The named volumes preserve data between runs.
