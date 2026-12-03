import json
import os
import time
from collections import defaultdict, deque
from datetime import datetime
import pymssql
from kafka import KafkaConsumer, KafkaProducer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092").split(",")

# 1. الاتصال بـ BankDB
conn = pymssql.connect(
    server=os.getenv("BANK_SQL_HOST", "host.docker.internal"),
    port=int(os.getenv("BANK_SQL_PORT", "1433")),
    user=os.environ["BANK_SQL_USER"],
    password=os.environ["BANK_SQL_PASSWORD"],
    database=os.getenv("BANK_BRONZE_DB", "BankDB"),
    charset="UTF-8",
)
cursor = conn.cursor()
print("✅ Connected to SQL Server (BankDB)")

# 2. تحميل الحسابات والمدن الأصلية والتجار من BankDB
def load_lookups():
    cursor.execute("""
        SELECT a.account_id, c.city
        FROM dbo.accounts a
        JOIN dbo.customers c ON c.customer_id = a.customer_id
    """)
    accounts = {row[0]: (row[1] or "").strip() for row in cursor.fetchall()}

    cursor.execute("SELECT merchant_id FROM dbo.merchants")
    merchants = {row[0] for row in cursor.fetchall()}

    return accounts, merchants

account_home_city, valid_merchants = load_lookups()
print(f"📦 Loaded {len(account_home_city)} accounts | {len(valid_merchants)} merchants")

if not account_home_city:
    raise RuntimeError("⚠️ جدول dbo.accounts فاضي في BankDB! لازم يكون فيه بيانات أولاً.")

recent_txns = defaultdict(deque)

# 3. إعداد Kafka Consumer & Alert Producer
consumer = KafkaConsumer(
    'bank_transactions',
    bootstrap_servers=KAFKA_BOOTSTRAP,
    group_id='bankdb-writer-group',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

alert_producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8')
)

print("🎧 Listening on 'bank_transactions' and writing to BankDB...")

try:
    for msg in consumer:
        tx = msg.value
        account_id = int(tx['account_id'])

        if account_id not in account_home_city:
            print(f"⚠️ Skipped: account_id={account_id} not found in dbo.accounts")
            continue

        raw_merchant = tx.get('merchant_id')
        merchant_id = int(raw_merchant) if raw_merchant not in (None, '') else None
        if merchant_id is not None and merchant_id not in valid_merchants:
            merchant_id = None  # تفادي خطأ Foreign Key

        amount = float(tx['amount'])
        tx_type = tx['type']
        channel = tx['channel']
        city = tx.get('city')
        balance_after = float(tx['balance_after']) if tx.get('balance_after') not in (None, '') else None
        txn_dt = datetime.strptime(tx['txn_time'][:19], '%Y-%m-%d %H:%M:%S')
        status = tx.get('status', 'Success')

        try:
            # أ) حفظ المعاملة في dbo.transactions واسترجاع txn_id المتولّد تلقائياً
            cursor.execute("""
                INSERT INTO dbo.transactions
                (account_id, merchant_id, amount, type, channel, city, balance_after, txn_time, status)
                OUTPUT INSERTED.txn_id
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (account_id, merchant_id, amount, tx_type, channel, city, balance_after, txn_dt, status))

            new_txn_id = int(cursor.fetchone()[0])

            # ب) فحص قواعد الاحتيال الثلاثة
            alerts = []
            if amount >= 40000:
                alerts.append(("LARGE_AMOUNT", "High", f"Amount {amount:,.2f} >= 40,000"))
            elif amount >= 15000:
                alerts.append(("LARGE_AMOUNT", "Medium", f"Amount {amount:,.2f} >= 15,000"))

            home_city = account_home_city.get(account_id)
            if home_city and city and city.strip() != home_city:
                alerts.append(("UNUSUAL_CITY", "Medium", f"Txn in '{city}' vs home '{home_city}'"))

            now = time.time()
            recent_txns[account_id].append(now)
            while recent_txns[account_id] and now - recent_txns[account_id][0] > 60:
                recent_txns[account_id].popleft()
            if len(recent_txns[account_id]) >= 3:
                alerts.append(("RAPID_SEQUENCE", "High", f"{len(recent_txns[account_id])} txns within 60s"))

            # ج) حفظ التنبيهات في dbo.alerts وإرسالها لـ fraud_alerts عشان Streamlit
            created_dt = datetime.now().replace(microsecond=0)
            for rule_name, severity, details in alerts:
                cursor.execute("""
                    INSERT INTO dbo.alerts (txn_id, rule_name, severity, created_at)
                    OUTPUT INSERTED.alert_id
                    VALUES (%s, %s, %s, %s)
                """, (new_txn_id, rule_name, severity, created_dt))

                new_alert_id = int(cursor.fetchone()[0])

                alert_producer.send('fraud_alerts', value={
                    "alert_id": new_alert_id,
                    "txn_id": new_txn_id,
                    "account_id": account_id,
                    "rule_name": rule_name,
                    "severity": severity,
                    "details": details,
                    "created_at": created_dt.strftime('%Y-%m-%d %H:%M:%S')
                })

            conn.commit()
            if alerts:
                print(f"🚨 [ALERT + SAVED] txn_id={new_txn_id} | Acc {account_id} | {[a[0] for a in alerts]}")
            else:
                print(f"✅ [OK + SAVED]    txn_id={new_txn_id} | Acc {account_id} | {amount:,.2f} EGP")

        except pymssql.Error as e:
            conn.rollback()
            print(f"❌ DB Error: {e}")

except KeyboardInterrupt:
    print("\n🛑 Consumer stopped.")
finally:
    cursor.close()
    conn.close()
    consumer.close()
    alert_producer.close()