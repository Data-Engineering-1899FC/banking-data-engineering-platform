import os
from datetime import datetime
import numpy as np
import pandas as pd
import pymssql
from airflow.sdk import dag, task

SILVER_DIR = "/opt/airflow/staging/silver"
GOLD_DIR   = "/opt/airflow/staging/gold"

# Matches the static rows already seeded in gold.dim_channel by create_BankDW.sql
CHANNEL_MAP = {"ATM": 1, "POS": 2, "Online": 3, "Mobile": 4}

# Dynamic Gold tables only (dims first, facts second)
GOLD_TABLES = [
    "dim_branch", "dim_merchant", "dim_customer", "dim_account",
    "fact_loans", "fact_loan_payments", "fact_alerts", "fact_transactions",
]


def to_date_key(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series).dt.strftime("%Y%m%d").astype(int)


@dag(
    dag_id="silver_to_gold_etl",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    tags=["banking", "etl", "pandas", "gold"],
)
def silver_to_gold_etl():

    # 1. TRANSFORM: Read Silver CSVs -> build the 8 Gold CSVs in Pandas
    @task
    def transform() -> None:
        os.makedirs(GOLD_DIR, exist_ok=True)

        # dim_branch
        br = pd.read_csv(f"{SILVER_DIR}/branches.csv")
        br.insert(0, "branch_key", br["branch_id"])
        br.rename(columns={"name": "branch_name"}).to_csv(f"{GOLD_DIR}/dim_branch.csv", index=False)

        # dim_merchant (includes the -1 "No merchant" member)
        me = pd.read_csv(f"{SILVER_DIR}/merchants.csv")
        me.insert(0, "merchant_key", me["merchant_id"])
        me = me.rename(columns={"name": "merchant_name"})
        unknown = pd.DataFrame([{"merchant_key": -1, "merchant_id": -1, "merchant_name": "No merchant", "category": "N/A", "city": "N/A"}])
        pd.concat([unknown, me], ignore_index=True).to_csv(f"{GOLD_DIR}/dim_merchant.csv", index=False)

        # dim_customer (derive gender from 13th digit of national_id & age_group from birth_date)
        cu = pd.read_csv(f"{SILVER_DIR}/customers.csv", dtype={"national_id": str})
        cu["gender"] = np.where(pd.to_numeric(cu["national_id"].str[12], errors="coerce") % 2 == 1, "Male", "Female")
        age = (pd.Timestamp.today() - pd.to_datetime(cu["birth_date"])).dt.days // 365
        cu["age_group"] = pd.cut(age, [-1, 24, 34, 44, 54, 64, 200], labels=["<25", "25-34", "35-44", "45-54", "55-64", "65+"]).astype(str)
        cu["customer_key"] = cu["customer_id"]
        cu[["customer_key", "customer_id", "name", "national_id", "gender", "birth_date", "age_group", "city", "join_date"]].to_csv(
            f"{GOLD_DIR}/dim_customer.csv", index=False
        )

        # dim_account (+ quick lookup dicts for facts)
        ac = pd.read_csv(f"{SILVER_DIR}/accounts.csv")
        acct_to_cust   = dict(zip(ac["account_id"], ac["customer_id"]))
        acct_to_branch = dict(zip(ac["account_id"], ac["branch_id"]))
        ac["account_key"] = ac["account_id"]
        ac[["account_key", "account_id", "type", "status", "open_date"]].rename(
            columns={"type": "account_type"}
        ).to_csv(f"{GOLD_DIR}/dim_account.csv", index=False)

        # fact_loans & fact_loan_payments
        lo = pd.read_csv(f"{SILVER_DIR}/loans.csv")
        loan_to_cust = dict(zip(lo["loan_id"], lo["customer_id"]))
        pd.DataFrame({
            "loan_key": lo["loan_id"], "loan_id": lo["loan_id"], "customer_key": lo["customer_id"],
            "start_date_key": to_date_key(lo["start_date"]), "amount": lo["amount"],
            "interest_rate": lo["interest_rate"], "term_months": lo["term_months"], "loan_status": lo["status"],
        }).to_csv(f"{GOLD_DIR}/fact_loans.csv", index=False)

        lp = pd.read_csv(f"{SILVER_DIR}/loan_payments.csv")
        pd.DataFrame({
            "payment_key": lp["payment_id"], "payment_id": lp["payment_id"], "loan_id": lp["loan_id"],
            "customer_key": lp["loan_id"].map(loan_to_cust), "date_key": to_date_key(lp["payment_date"]),
            "amount": lp["amount"], "payment_status": lp["status"],
        }).to_csv(f"{GOLD_DIR}/fact_loan_payments.csv", index=False)

        # fact_alerts & fact_transactions
        tx = pd.read_csv(f"{SILVER_DIR}/transactions.csv", dtype={"merchant_id": "Int64"})
        al = pd.read_csv(f"{SILVER_DIR}/alerts.csv").merge(tx[["txn_id", "account_id"]], on="txn_id")
        pd.DataFrame({
            "alert_key": al["alert_id"], "alert_id": al["alert_id"], "txn_id": al["txn_id"],
            "date_key": to_date_key(al["created_at"]), "customer_key": al["account_id"].map(acct_to_cust),
            "account_key": al["account_id"], "rule_name": al["rule_name"],
            "severity": al["severity"], "created_at": al["created_at"],
        }).to_csv(f"{GOLD_DIR}/fact_alerts.csv", index=False)

        ts = pd.to_datetime(tx["txn_time"])
        pd.DataFrame({
            "txn_key": tx["txn_id"], "txn_id": tx["txn_id"],
            "date_key": ts.dt.strftime("%Y%m%d").astype(int), "txn_hour": ts.dt.hour,
            "customer_key": tx["account_id"].map(acct_to_cust), "account_key": tx["account_id"],
            "branch_key": tx["account_id"].map(acct_to_branch),
            "merchant_key": tx["merchant_id"].fillna(-1).astype(int),   # -1 = No merchant
            "channel_key": tx["channel"].map(CHANNEL_MAP), "txn_type": tx["type"],
            "txn_status": tx["status"], "txn_city": tx["city"],
            "amount": tx["amount"], "balance_after": tx["balance_after"], "txn_time": tx["txn_time"],
        }).to_csv(f"{GOLD_DIR}/fact_transactions.csv", index=False)
        print("[TRANSFORM] All 8 Gold CSVs ready.")

    # 2. LOAD: Clear the 8 dynamic Gold tables and bulk-stream from CSVs
    @task
    def load() -> None:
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

        try:
            for table in reversed(GOLD_TABLES):
                cur.execute(f"DELETE FROM gold.{table}")
            conn.commit()

            for table in GOLD_TABLES:
                total = 0
                for chunk in pd.read_csv(f"{GOLD_DIR}/{table}.csv",chunksize=100_000,dtype={"national_id": str},keep_default_na=False,na_values=[""],):
                    rows = list(chunk.astype(object).where(chunk.notna(), None).itertuples(index=False, name=None))
                    conn.bulk_copy(f"gold.{table}", rows, batch_size=50_000)
                    total += len(chunk)
                conn.commit()
                print(f"[LOAD] gold.{table}: {total:,} rows")
        finally:
            conn.close()

    transform() >> load()


silver_to_gold_etl()