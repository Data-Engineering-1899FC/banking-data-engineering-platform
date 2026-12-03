# Kafka Streaming Layer – Setup & Integration Guide

Live transactions flow **Kafka → `BankDB.dbo` (Bronze) → Airflow `kafka_incremental_silver` → `BankDW.silver` → `BankDW.gold`**.
Kafka never talks to Airflow directly. The two are joined by `BankDB.dbo.transactions`, which the consumer writes to and the 5-minute DAG already reads with its `MAX(txn_id)` watermark.

```
live_producer.py / Streamlit ──► [bank_transactions] ──► consumer.py ──► BankDB.dbo.transactions + dbo.alerts
                                                              │                     │
                                                              └─► [fraud_alerts]    └─► Airflow (*/5 min) ─► silver ─► gold
```

## 0. Where to put the files

Unzip into your Airflow folder so you get:

```
D:\VS Code\airflow\
├── dags\ ...                (existing)
├── docker-compose.yaml      (existing Airflow)
└── kafka\
    ├── docker-compose.yml   Kafka + Kafka-UI + topic init + consumer
    ├── .env.example         copy to .env (same SQL values as Airflow)
    ├── sql\prepare_bankdb_for_kafka.sql
    └── streaming\
        ├── common.py        shared config (env vars, pymssql, city normaliser)
        ├── consumer.py      Kafka → BankDB.dbo + fraud rules
        ├── live_producer.py synthetic live txns for REAL BankDB accounts
        ├── streamlit_app.py live monitor (Kafka + Bronze/Silver/Gold watermarks)
        ├── Dockerfile, requirements*.txt
```

Kafka runs as its own compose project (`bank-kafka`), so it starts and stops without touching Airflow. The ports don't clash with Airflow: Kafka uses 9092 and Kafka-UI uses 8085.

## 1. Start Kafka (Docker Desktop must be running)

```powershell
cd "D:\VS Code\airflow\kafka"
Copy-Item .env.example .env        # then edit .env: same BANK_SQL_* values as your Airflow .env
docker compose up -d
docker compose ps                  # kafka = healthy, kafka-ui = running, kafka-init = exited (0)
docker logs kafka-init             # should list: bank_transactions, fraud_alerts
```

Open **http://localhost:8085** (Kafka-UI) and confirm the `BankingCluster` cluster shows both topics.

**Smoke test (optional):**

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic smoke_test
# type: hello  → Ctrl+C
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic smoke_test --from-beginning --max-messages 1
```

## 2. Prepare BankDB (once)

1. Make sure the **`seed_bronze_db`** DAG has run, so `BankDB.dbo.accounts` and `transactions` hold the history.
2. In SSMS run **`sql/prepare_bankdb_for_kafka.sql`**. It:
   - confirms `txn_id` / `alert_id` are `IDENTITY`, which the consumer needs for `OUTPUT INSERTED.*`.
   - runs `DBCC CHECKIDENT` so new live IDs continue **after** the seeded `MAX(txn_id)`. Without this step you get PK collisions, and your Silver watermark would miss rows.
   - lists CHECK constraints and the spellings of `type` / `channel` / `status` / `rule_name` already in use, so streamed values match them.

## 3. Start the consumer (in Docker, next to Kafka)

```powershell
docker compose --profile stream up -d --build
docker logs -f kafka-consumer      # ✅ Connected … 📦 Lookups loaded … 🎧 Listening …
```

The consumer reaches SQL Server through `host.docker.internal:1433` with SQL auth, the same way Airflow does. If it crashes, Docker restarts it. Offsets are committed only **after** the SQL commit, so no message is lost.

## 4. Stream live transactions

**Option A – inside Docker (no local Python needed):**

```powershell
docker compose --profile stream run --rm kafka-consumer python live_producer.py --delay 1
```

**Option B – from Windows (also needed for Streamlit):**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r streaming\requirements.txt
python streaming\live_producer.py --delay 1          # --count 200 to stop after 200
```

About 10% of transactions are large, about 10% happen in an unusual city, and about 3% come as rapid 3-transaction bursts. Together these trigger all three fraud rules without flooding `dbo.alerts`.

## 5. Let Airflow pick them up

In the Airflow UI, **unpause `kafka_incremental_silver`**. Within 5 minutes the new `txn_id`s appear in `BankDW.silver.transactions`. Check with section 5 of the SQL script.

## 6. Live demo dashboard

```powershell
streamlit run streaming\streamlit_app.py
```

The dashboard shows the Bronze, Silver and Gold watermarks side by side, so you can watch a transaction travel through the whole pipeline. It also tails both topics and has a **🧨 fraud scenario** button.

## What changed vs. the files from the Kafka role

| Original | Change | Why |
|---|---|---|
| `BankDB_final`, `pyodbc`, Windows auth, hard-coded server | `BankDB`, `pymssql`, `BANK_SQL_*` env vars | Same DB, driver and credentials as Airflow, and it runs inside Docker |
| `docker-compose.yml` (`kafka:latest`) | Pinned `3.9.0`, `CLUSTER_ID`, data volume, healthcheck, auto topic creation, consumer service | Reproducible builds, and topics/messages survive restarts |
| consumer `auto_offset_reset='latest'` + auto-commit | `earliest` + manual commit after the SQL commit | Messages sent while the consumer is down are no longer lost |
| `RAPID_SEQUENCE` based on processing time | Based on `txn_time` (event time) | Replaying a backlog no longer creates false alerts |
| City comparison on raw text | Normalised (spaces, `ة/ه`, `أ/ا`) | Dirty Bronze city names caused false `UNUSUAL_CITY` alerts |
| `live_producer` picked a random city | Uses the account's home city 90% of the time, plus bursts | Before, about 85% of transactions were flagged |
| Streamlit read the whole topic every 2 s | Seeks to the last 25 messages per partition, adds SQL watermarks | Stays fast with millions of messages |
| `schema.sql` (`BankingDWH`) | **Dropped** | Duplicates `BankDW.gold.fact_transactions` / `fact_alerts` |
| `load_seed_data.py` | **Dropped** | Replaced by your `seed_bronze_db` DAG |
| `producer.py` (CSV replay) | **Dropped** | Would re-insert history that is already seeded, creating duplicates |

## Troubleshooting

- **`NoBrokersAvailable`**: Kafka isn't healthy yet. Check `docker compose ps`. Scripts on Windows use `localhost:9092`; containers use `kafka:29092`.
- **Consumer can't log in to SQL Server**: use the same `.env` values that work for Airflow. Check that TCP/IP is enabled on port 1433, SQL auth is enabled, and the login can `INSERT` into `BankDB.dbo.transactions` / `alerts` and `SELECT` from `BankDW`.
- **`Rejected by SQL Server … CHECK constraint`**: a streamed value (for example `status='Success'`) isn't allowed by the constraint. Align it with the output of step 2.
- **Port 9092 or 8085 already in use**: change only the **left** side of the port mapping.
- **Reset everything**: `docker compose --profile stream down -v`. This deletes all topics and messages.

## Still to do (Airflow side)

1. Extend `kafka_incremental_silver` with a final task that appends new Silver transactions to `gold.fact_transactions` (`txn_key = txn_id`, `merchant_key = -1` when there is no merchant).
2. Optionally add live `dbo.alerts` → `silver.alerts` → `gold.fact_alerts` to the same DAG.
