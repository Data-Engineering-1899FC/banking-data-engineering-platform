import os
from datetime import datetime
import pandas as pd
import pymssql
from airflow.sdk import dag, task

INC_BRONZE = "/opt/airflow/staging/inc_bronze/transactions.csv"
INC_SILVER = "/opt/airflow/staging/inc_silver"


def get_conn(database: str):
    return pymssql.connect(
        server=os.environ["BANK_SQL_HOST"],
        port=int(os.environ.get("BANK_SQL_PORT", "1433")),
        user=os.environ["BANK_SQL_USER"],
        password=os.environ["BANK_SQL_PASSWORD"],
        database=database,
        charset="UTF-8",
        timeout=300,
    )


@dag(
    dag_id="kafka_incremental_silver",
    start_date=datetime(2026, 11, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["banking", "kafka", "incremental", "silver"],
)
def kafka_incremental_silver():

    # 1. EXTRACT: Pull only new Kafka transactions since the last processed txn_id
    @task.short_circuit
    def extract_new() -> bool:
        os.makedirs(os.path.dirname(INC_BRONZE), exist_ok=True)

        with get_conn("BankDW") as dw_conn:
            cur = dw_conn.cursor()
            cur.execute("""
                SELECT ISNULL(MAX(id_val), 0) FROM (
                    SELECT MAX(txn_id) AS id_val FROM silver.transactions
                    UNION ALL
                    SELECT MAX(TRY_CAST(source_key AS BIGINT))
                    FROM silver.rejected_rows WHERE source_table = 'transactions'
                ) AS t
            """)
            last_id = int(cur.fetchone()[0])

        with get_conn("BankDB") as db_conn:
            tx = pd.read_sql(
                """
                SELECT txn_id, account_id, merchant_id, amount, type,
                       channel, city, balance_after, txn_time, status
                FROM dbo.transactions
                WHERE txn_id > %s
                ORDER BY txn_id
                """,
                db_conn,
                params=(last_id,),
            )

        if tx.empty:
            print(f"[EXTRACT] No new transactions after txn_id={last_id}")
            return False

        tx["merchant_id"] = tx["merchant_id"].astype("Int64")
        tx.to_csv(INC_BRONZE, index=False)
        print(f"[EXTRACT] Pulled {len(tx):,} new transactions")
        return True

    # 2. TRANSFORM: Clean new transactions in Pandas
    @task
    def transform_new() -> None:
        os.makedirs(INC_SILVER, exist_ok=True)
        tx = pd.read_csv(INC_BRONZE, dtype={"merchant_id": "Int64"})
        for col in ["type", "channel", "city", "status"]:
            tx[col] = tx[col].astype("string").str.strip()

        neg = tx["amount"] <= 0
        rej_neg = pd.DataFrame({"source_table": "transactions", "source_key": tx.loc[neg, "txn_id"].astype(str), "reason": "Amount <= 0"})
        tx = tx[~neg]

        dups = tx.duplicated(subset=["account_id", "merchant_id", "amount", "type", "channel", "city", "txn_time", "status"])
        rej_dup = pd.DataFrame({"source_table": "transactions", "source_key": tx.loc[dups, "txn_id"].astype(str), "reason": "Duplicate transaction"})
        tx = tx[~dups]

        rej_df = pd.concat([rej_neg, rej_dup], ignore_index=True)
        tx.to_csv(f"{INC_SILVER}/transactions.csv", index=False)
        rej_df.to_csv(f"{INC_SILVER}/rejected_rows.csv", index=False)
        print(f"[TRANSFORM] Clean: {len(tx):,} | Rejected: {len(rej_df):,}")

    # 3. LOAD: Append new clean & rejected rows into BankDW.silver
    @task
    def load_new() -> None:
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with get_conn("BankDW") as conn:
            for table in ["transactions", "rejected_rows"]:
                df = pd.read_csv(f"{INC_SILVER}/{table}.csv", dtype={"merchant_id": "Int64", "source_key": str})
                if df.empty:
                    continue
                df["rejected_at" if table == "rejected_rows" else "loaded_at"] = now
                rows = list(df.astype(object).where(df.notna(), None).itertuples(index=False, name=None))
                col_ids = [2, 3, 4, 5] if table == "rejected_rows" else None
                conn.bulk_copy(f"silver.{table}", rows, column_ids=col_ids, batch_size=10_000)
                print(f"[LOAD] Appended {len(df):,} rows to silver.{table}")
            conn.commit()

    extract_new() >> transform_new() >> load_new()


kafka_incremental_silver()