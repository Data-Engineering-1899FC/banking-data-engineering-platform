import json
import os
import random
import time
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv
import pymssql
from kafka import KafkaProducer

BASE_DIR = Path(__file__).resolve().parents[2]  # D:\airflow_final\airflow
load_dotenv(BASE_DIR / "kafka" / ".env")
load_dotenv(BASE_DIR / ".env", override=False)

raw_host = os.getenv("BANK_SQL_HOST", "127.0.0.1").strip()
if raw_host in ("", "host.docker.internal", "localhost"):
    sql_host = "127.0.0.1"
else:
    sql_host = raw_host

conn_kwargs = {
    "server": sql_host,
    "user": os.getenv("BANK_SQL_USER", "airflow_user").strip(),
    "password": os.getenv("BANK_SQL_PASSWORD", "airflow123").strip(),
    "database": os.getenv("BANK_BRONZE_DB", "BankDB").strip(),
    "charset": "UTF-8",
}
if "\\" not in sql_host:
    conn_kwargs["port"] = int(os.getenv("BANK_SQL_PORT", "1433"))

conn = pymssql.connect(**conn_kwargs)
cur = conn.cursor()
cur.execute("SELECT account_id FROM dbo.accounts")
VALID_ACCOUNTS = [r[0] for r in cur.fetchall()]
cur.execute("SELECT merchant_id FROM dbo.merchants")
VALID_MERCHANTS = [r[0] for r in cur.fetchall()]
conn.close()

if not VALID_ACCOUNTS:
    raise RuntimeError("⚠️ جدول dbo.accounts فاضي في BankDB!")

producer = KafkaProducer(
    bootstrap_servers=[s.strip() for s in os.getenv("KAFKA_BOOTSTRAP", "localhost:9092").split(",") if s.strip()],
    key_serializer=lambda k: str(k).encode("utf-8"),
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
)

CITIES = ["القاهرة", "الجيزة", "الإسكندرية", "بورسعيد", "أسوان", "الغردقة", "المنصورة"]
TX_TYPES = ["Deposit", "Withdrawal", "Purchase", "Transfer"]
CHANNELS = ["ATM", "Mobile", "POS", "Online"]

print(f"🚀 Generator ready with {len(VALID_ACCOUNTS)} real accounts from BankDB...")
counter = 1

try:
    while True:
        account_id = random.choice(VALID_ACCOUNTS)
        tx_type = random.choice(TX_TYPES)
        channel = random.choice(CHANNELS)
        city = random.choice(CITIES)
        amount = round(random.uniform(16000, 65000), 2) if random.random() < 0.2 else round(random.uniform(100, 5000), 2)

        txn = {
            "txn_id": f"GEN-{int(time.time() * 1000)}-{counter}",
            "account_id": str(account_id),
            "merchant_id": random.choice(VALID_MERCHANTS) if (tx_type == "Purchase" and VALID_MERCHANTS) else None,
            "amount": str(amount),
            "type": tx_type,
            "channel": channel,
            "city": city,
            "balance_after": str(round(random.uniform(5000, 100000), 2)),
            "txn_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "status": "Success",
        }

        producer.send("bank_transactions", key=txn["account_id"], value=txn)
        producer.flush()
        print(f"[SENT #{counter}] Acc: {account_id} | {amount:,.2f} EGP | {city} | {tx_type}")
        counter += 1
        time.sleep(1.5)
except KeyboardInterrupt:
    print("\n🛑 Generator stopped.")
finally:
    producer.close()