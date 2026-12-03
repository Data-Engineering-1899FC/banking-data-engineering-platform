import os
from datetime import datetime
import pandas as pd
import pymssql
from airflow.sdk import dag, task

RAW_DIR = "/opt/airflow/data/raw"

# Parent -> child order (required by BankDB foreign keys)
BRONZE_TABLES = {
    "branches":      ["branches.csv"],
    "merchants":     ["merchants.csv"],
    "customers":     ["customers.csv"],
    "accounts":      ["accounts.csv"],
    "loans":         ["loans.csv"],
    "loan_payments": ["loan_payments.csv"],
    "transactions":  ["transactions.csv"],
    "alerts":        ["alerts.csv"],
}


@dag(
    dag_id="seed_bronze_db",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    tags=["banking", "bronze", "seed"],
)
def seed_bronze_db():

    @task
    def seed_bankdb() -> None:
        conn = pymssql.connect(
            server=os.environ["BANK_SQL_HOST"],
            port=int(os.environ.get("BANK_SQL_PORT", "1433")),
            user=os.environ["BANK_SQL_USER"],
            password=os.environ["BANK_SQL_PASSWORD"],
            database="BankDB",
            charset="UTF-8",
            timeout=600,
        )
        cur = conn.cursor()

        try:
            # Step A: Clear existing Bronze rows in child -> parent order
            for table in reversed(list(BRONZE_TABLES)):
                cur.execute(f"DELETE FROM dbo.{table}")
            conn.commit()

            # Step B: Stream raw CSVs into BankDB.dbo (preserving CSV IDs)
            for table, files in BRONZE_TABLES.items():
                total = 0
                for fname in files:
                    for chunk in pd.read_csv(
                        f"{RAW_DIR}/{fname}",
                        chunksize=100_000,
                        encoding="utf-8-sig",
                        dtype={"national_id": str, "phone": str, "merchant_id": "Int64"},
                    ):
                        rows = list(chunk.astype(object).where(chunk.notna(), None).itertuples(index=False, name=None))
                        conn.bulk_copy(f"dbo.{table}", rows, batch_size=50_000)
                        total += len(chunk)

                conn.commit()
                print(f"[SEED] BankDB.dbo.{table}: {total:,} rows")

            # Step C: Confirm IDs & identity seeds for Kafka's live inserts
            for table, id_col in [("transactions", "txn_id"), ("alerts", "alert_id")]:
                cur.execute(f"SELECT COUNT(*), MAX({id_col}), IDENT_CURRENT('dbo.{table}') FROM dbo.{table}")
                cnt, max_id, ident = cur.fetchone()
                print(f"[CHECK] dbo.{table} -> rows={cnt:,} | MAX({id_col})={max_id:,} | IDENT_CURRENT={int(ident):,}")
        finally:
            conn.close()

    seed_bankdb()


seed_bronze_db()