import json
import time
from datetime import datetime
import pandas as pd
import streamlit as st
from kafka import KafkaProducer, KafkaConsumer

st.set_page_config(page_title="Banking Real-Time Kafka Monitor", layout="wide")
st.title("🏦 نظام مراقبة المعاملات البنكية اللحظية (Apache Kafka)")

@st.cache_resource
def get_producer():
    return KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        key_serializer=lambda k: str(k).encode('utf-8'),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8')
    )

# القائمة الجانبية: إرسال عملية حية يدوياً وقت المناقشة
with st.sidebar:
    st.header("إرسال معاملة بنكية حية")
    account_id = st.number_input("رقم الحساب (Account ID)", min_value=1, max_value=77894, value=1)
    tx_type = st.selectbox("نوع العملية", ["Deposit", "Withdrawal", "Purchase", "Transfer"])
    channel = st.selectbox("القناة (Channel)", ["ATM", "Mobile", "POS", "Online"])
    city = st.selectbox("المدينة", ["القاهرة", "الجيزة", "الإسكندرية", "أسوان", "الغردقة", "بورسعيد", "المنصورة", "أسيوط"])
    amount = st.number_input("المبلغ (EGP)", min_value=10.0, value=5000.0, step=1000.0)
    balance_after = st.number_input("الرصيد بعد العملية", min_value=0.0, value=25000.0, step=500.0)
    merchant_id = st.number_input("رقم التاجر (للشراء فقط)", min_value=0, value=1499) if tx_type == "Purchase" else None

    if st.button("إرسال العملية عبر Kafka 🚀", use_container_width=True):
        producer = get_producer()
        tx_payload = {
            "txn_id": f"LIVE-{int(time.time())}",
            "account_id": str(int(account_id)),
            "merchant_id": int(merchant_id) if merchant_id else None,
            "amount": str(float(amount)),
            "type": tx_type,
            "channel": channel,
            "city": city,
            "balance_after": str(float(balance_after)),
            "txn_time": datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            "status": "Success"
        }
        producer.send('bank_transactions', key=tx_payload['account_id'], value=tx_payload)
        producer.flush()
        st.success(f"تم إرسال عملية {tx_type} بقيمة {amount:,.2f} جنيه إلى Kafka!")

def fetch_latest_messages(topic, max_records=25):
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='earliest',
        consumer_timeout_ms=300,
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )
    items = [m.value for m in consumer]
    consumer.close()
    return items[-max_records:][::-1]

# مفتاح التحديث التلقائي اللحظي
auto_refresh = st.toggle("⚡ تفعيل التحديث التلقائي (Live كل ثانيتين)", value=True)

@st.fragment(run_every=2 if auto_refresh else None)
def render_live_tables():
    st.caption(f"آخر تحديث: {datetime.now().strftime('%H:%M:%S')}")

    st.subheader("🚨 تنبيهات الاحتيال اللحظية (fraud_alerts)")
    alerts = fetch_latest_messages('fraud_alerts')
    if alerts:
        st.error(f"تم اكتشاف {len(alerts)} تنبيه احتيال!")
        df_alerts = pd.DataFrame(alerts).sort_values(by='created_at', ascending=False)
        st.dataframe(df_alerts, use_container_width=True, hide_index=True)
    else:
        st.success("لا توجد تنبيهات احتيال حالياً.")

    st.subheader("📊 أحدث المعاملات (bank_transactions)")
    txns = fetch_latest_messages('bank_transactions')
    if txns:
        df_txns = pd.DataFrame(txns).sort_values(by='txn_time', ascending=False)
        st.dataframe(df_txns, use_container_width=True, hide_index=True)
    else:
        st.info("لا توجد معاملات بعد. شغّل producer.py أو أرسل عملية من القائمة الجانبية.")

render_live_tables()