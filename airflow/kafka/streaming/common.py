import os
from pathlib import Path

import pymssql


def _load_env_file():
    env_path = Path(__file__).resolve().parent.parent / ".env"
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_env_file()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092").split(",")
TXN_TOPIC = os.getenv("KAFKA_TXN_TOPIC", "bank_transactions")
ALERT_TOPIC = os.getenv("KAFKA_ALERT_TOPIC", "fraud_alerts")
BRONZE_DB = os.getenv("BANK_BRONZE_DB", "BankDB")
DW_DB = os.getenv("BANK_DW_DB", "BankDW")


def sql_connect(database=BRONZE_DB, autocommit=False):
    return pymssql.connect(
        server=os.environ["BANK_SQL_HOST"],
        port=int(os.getenv("BANK_SQL_PORT", "1433")),
        user=os.environ["BANK_SQL_USER"],
        password=os.environ["BANK_SQL_PASSWORD"],
        database=database,
        charset="UTF-8",
        autocommit=autocommit,
        login_timeout=15,
    )


# Bronze city values are dirty (spaces, ة/ه, أ/ا variants); normalise before comparing
_ARABIC_VARIANTS = str.maketrans({"أ": "ا", "إ": "ا", "آ": "ا", "ة": "ه", "ى": "ي"})


def norm_city(city):
    if city is None:
        return None
    cleaned = " ".join(str(city).split()).translate(_ARABIC_VARIANTS)
    return cleaned or None
