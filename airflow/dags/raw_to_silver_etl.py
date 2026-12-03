import os
from datetime import datetime
import pandas as pd
import pymssql
from airflow.sdk import dag, task

RAW_DIR = "/opt/airflow/data/raw"
BRONZE_DIR = "/opt/airflow/staging/bronze"
SILVER_DIR = "/opt/airflow/staging/silver"

TABLES = {
    "branches":      (["branches.csv"],      ["branch_id", "name", "city", "manager"]),
    "merchants":     (["merchants.csv"],     ["merchant_id", "name", "category", "city"]),
    "customers":     (["customers.csv"],     ["customer_id", "name", "national_id", "birth_date", "city", "phone", "email", "join_date"]),
    "accounts":      (["accounts.csv"],      ["account_id", "customer_id", "branch_id", "type", "balance", "open_date", "status"]),
    "loans":         (["loans.csv"],         ["loan_id", "customer_id", "amount", "interest_rate", "term_months", "start_date", "status"]),
    "loan_payments": (["loan_payments.csv"], ["payment_id", "loan_id", "amount", "payment_date", "status"]),
    "transactions":  (
        ["transactions.csv"],
        ["txn_id", "account_id", "merchant_id", "amount", "type", "channel", "city", "balance_after", "txn_time", "status"],
    ),
    "alerts":        (["alerts.csv"],        ["alert_id", "txn_id", "rule_name", "severity", "created_at"]),
}

CITY_FIXES = {"القاهره": "القاهرة", "الجيزه": "الجيزة", "اسكندرية": "الإسكندرية", "المنصوره": "المنصورة"}


def trim_strings(df: pd.DataFrame) -> pd.DataFrame:
    for col in df.select_dtypes(include=["object", "string"]).columns:
        df[col] = df[col].str.strip()
    return df


@dag(
    dag_id="raw_to_silver_etl",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    tags=["banking", "etl", "pandas", "silver"],
)
def raw_to_silver_etl():

    # 1. EXTRACT: Read raw CSVs and save combined tables into staging/bronze/
    @task
    def extract() -> str:
        os.makedirs(BRONZE_DIR, exist_ok=True)
        for table, (files, cols) in TABLES.items():
            df = pd.concat(
                [pd.read_csv(f"{RAW_DIR}/{f}", usecols=cols, dtype=str, encoding="utf-8-sig") for f in files],
                ignore_index=True,
            )
            df[cols].to_csv(f"{BRONZE_DIR}/{table}.csv", index=False)
            print(f"[EXTRACT] {table}: {len(df):,} rows")
        return BRONZE_DIR

    # 2. TRANSFORM: Clean in Pandas and save into staging/silver/
    @task
    def transform(bronze_dir: str) -> str:
        os.makedirs(SILVER_DIR, exist_ok=True)
        rejected = []

        def reject(table: str, keys, reason):
            if len(keys):
                rejected.append(pd.DataFrame({"source_table": table, "source_key": keys, "reason": reason}))

        # Customers: clean text, fix city typos, validate emails, impute DOB from national_id, deduplicate
        cust = trim_strings(pd.read_csv(f"{bronze_dir}/customers.csv", dtype={"national_id": str, "phone": str}))
        cust["name"] = cust["name"].str.replace(r"\s+", " ", regex=True)
        cust["city"] = cust["city"].replace(CITY_FIXES)
        cust["email"] = cust["email"].where(cust["email"].str.contains(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", na=False))
        nid = cust["national_id"]
        cust["birth_date"] = cust["birth_date"].fillna(
            nid.str[0].map({"2": "19", "3": "20"}) + nid.str[1:3] + "-" + nid.str[3:5] + "-" + nid.str[5:7]
        )

        # Find the lowest customer_id sharing (name, birth_date) + phone or email
        cust = cust.sort_values("customer_id")
        canon = pd.concat([
            cust.groupby(["name", "birth_date", "phone"])["customer_id"].transform("min"),
            cust.groupby(["name", "birth_date", "email"])["customer_id"].transform("min"),
        ], axis=1).min(axis=1).fillna(cust["customer_id"]).astype("int64")

        is_dup = cust["customer_id"] != canon
        dup_map = dict(zip(cust.loc[is_dup, "customer_id"], canon[is_dup]))
        reject("customers", cust.loc[is_dup, "customer_id"].astype(str), "Duplicate customer (canonical=" + canon[is_dup].astype(str) + ")")
        cust[~is_dup].drop_duplicates("national_id").to_csv(f"{SILVER_DIR}/customers.csv", index=False)

        # Branches, merchants, accounts, loans, loan_payments (remapping duplicate customer_ids)
        for table in ["branches", "merchants", "accounts", "loans", "loan_payments"]:
            df = trim_strings(pd.read_csv(f"{bronze_dir}/{table}.csv"))
            if "customer_id" in df.columns:
                df["customer_id"] = df["customer_id"].replace(dup_map)
            df.to_csv(f"{SILVER_DIR}/{table}.csv", index=False)

        # Transactions: reject negative/zero amounts and exact duplicates
        tx = trim_strings(pd.read_csv(f"{bronze_dir}/transactions.csv", dtype={"merchant_id": "Int64"})).sort_values("txn_id")
        neg = tx["amount"] <= 0
        reject("transactions", tx.loc[neg, "txn_id"].astype(str), "Amount <= 0")
        tx = tx[~neg]

        dups = tx.duplicated(subset=["account_id", "merchant_id", "amount", "type", "channel", "city", "txn_time", "status"])
        reject("transactions", tx.loc[dups, "txn_id"].astype(str), "Duplicate transaction")
        tx = tx[~dups]

        valid_txns = set(tx["txn_id"])
        tx.to_csv(f"{SILVER_DIR}/transactions.csv", index=False)
        del tx

        # Alerts: reject any alert pointing to a rejected transaction
        al = trim_strings(pd.read_csv(f"{bronze_dir}/alerts.csv"))
        orphan = ~al["txn_id"].isin(valid_txns)
        reject("alerts", al.loc[orphan, "alert_id"].astype(str), "Orphan alert (rejected txn)")
        al[~orphan].to_csv(f"{SILVER_DIR}/alerts.csv", index=False)

        # Save all quarantined rows
        rej_df = pd.concat(rejected, ignore_index=True) if rejected else pd.DataFrame(columns=["source_table", "source_key", "reason"])
        rej_df.to_csv(f"{SILVER_DIR}/rejected_rows.csv", index=False)
        print(f"[TRANSFORM] DONE | Rejected total: {len(rej_df):,}")
        return SILVER_DIR

    # 3. LOAD: Fast bulk stream into BankDW.silver using pymssql.bulk_copy()
    @task
    def load(silver_dir: str) -> None:
        conn = pymssql.connect(
            server=os.environ["BANK_SQL_HOST"],
            port=int(os.environ.get("BANK_SQL_PORT", "1433")),
            user=os.environ["BANK_SQL_USER"],
            password=os.environ["BANK_SQL_PASSWORD"],
            database="BankDW",
            charset="UTF-8",
            timeout=600,
        )
        cur = conn.cursor()

        silver_tables = [
            "branches", "merchants", "customers", "accounts",
            "loans", "loan_payments", "transactions", "alerts", "rejected_rows",
        ]

        try:
            # Step A: Clear existing rows (child -> parent order)
            for table in reversed(silver_tables):
                cur.execute(f"DELETE FROM silver.{table}")
            conn.commit()

            # Step B: Stream each clean CSV into BankDW.silver in 100k chunks
            now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            for table in silver_tables:
                total = 0
                for chunk in pd.read_csv(
                    f"{silver_dir}/{table}.csv",
                    chunksize=100_000,
                    dtype={"national_id": str, "phone": str, "source_key": str, "merchant_id": "Int64"},
                ):
                    chunk["rejected_at" if table == "rejected_rows" else "loaded_at"] = now
                    rows = list(chunk.astype(object).where(chunk.notna(), None).itertuples(index=False, name=None))
                    col_ids = [2, 3, 4, 5] if table == "rejected_rows" else None
                    conn.bulk_copy(f"silver.{table}", rows, column_ids=col_ids, batch_size=50_000)
                    total += len(chunk)

                conn.commit()
                print(f"[LOAD] silver.{table}: {total:,} rows")
        finally:
            conn.close()

    load(transform(extract()))


raw_to_silver_etl()