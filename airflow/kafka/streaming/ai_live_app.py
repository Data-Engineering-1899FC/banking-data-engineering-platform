import os
import time
import joblib
import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

# استيراد pymssql بشكل اختياري عشان التطبيق يشتغل على Streamlit Cloud بدون أخطاء
try:
    import pymssql
    PYMSSQL_AVAILABLE = True
except ImportError:
    PYMSSQL_AVAILABLE = False

st.set_page_config(page_title="Live AI Fraud Detection", page_icon="🤖", layout="wide")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
MODEL_PATH = os.path.join(BASE_DIR, "fraud_model.joblib")

# إعدادات SQL Server المحلية (تُستخدم فقط عند التشغيل على جهازك)
SQL_HOST = os.getenv("BANK_SQL_HOST", "localhost")
SQL_PORT = int(os.getenv("BANK_SQL_PORT", "1433"))
SQL_USER = os.getenv("BANK_SQL_USER", "airflow_user")
SQL_PASSWORD = os.getenv("BANK_SQL_PASSWORD", "airflow123")

# القيم الفعلية المطابقة لـ BankDW.gold
TXN_TYPES = ["Purchase", "Withdrawal", "Transfer", "Deposit"]
CHANNELS = ["Online", "Mobile", "POS", "ATM"]
CATEGORIES = [
    "سوبر ماركت",
    "مطعم",
    "سفر وطيران",
    "فواتير ومرافق",
    "محطة وقود",
    "اتصالات",
    "ترفيه",
    "N/A",
]

FEATURE_COLS = [
    "amount", "txn_hour", "balance_after", "is_weekend",
    "is_city_mismatch", "cust_avg_amount", "amount_to_avg_ratio",
    "amount_zscore", "cust_total_txns", "txn_type", "channel_name", "merchant_category",
]


@st.cache_resource
def load_model():
    return joblib.load(MODEL_PATH)


def _pick_col(df: pd.DataFrame, candidates: list[str], default):
    for col in candidates:
        if col in df.columns:
            return df[col]
    return pd.Series([default] * len(df), index=df.index)


def fetch_real_kafka_batch(limit: int = 20):
    """يحاول سحب أحدث معاملات Kafka من BankDB المحلي. يرجع (df, True) لو نجح، أو (None, False) لو فشل."""
    if not PYMSSQL_AVAILABLE:
        return None, False
    try:
        conn = pymssql.connect(
            server=SQL_HOST,
            port=SQL_PORT,
            user=SQL_USER,
            password=SQL_PASSWORD,
            database="BankDB",
            login_timeout=2,
            timeout=5,
        )
        try:
            raw_df = pd.read_sql(
                f"SELECT TOP {int(limit)} * FROM dbo.transactions ORDER BY txn_id DESC;",
                conn,
            )
        finally:
            conn.close()

        if raw_df.empty:
            return None, False

        txn_dt = pd.to_datetime(_pick_col(raw_df, ["txn_time", "created_at"], pd.Timestamp.now()), errors="coerce")
        amt = pd.to_numeric(_pick_col(raw_df, ["amount"], 0.0), errors="coerce").fillna(0.0)
        bal = pd.to_numeric(_pick_col(raw_df, ["balance_after"], 0.0), errors="coerce").fillna(0.0)

        avg_amt = float(amt.mean()) if len(amt) and amt.mean() > 0 else 2500.0
        std_amt = float(amt.std()) if len(amt) > 1 and amt.std() > 0 else 1000.0

        prepared = pd.DataFrame({
            "txn_id": _pick_col(raw_df, ["txn_id"], 0),
            "amount": amt,
            "txn_hour": txn_dt.dt.hour.fillna(12).astype(int),
            "balance_after": bal,
            "is_weekend": txn_dt.dt.dayofweek.isin([4, 5]).astype(int),
            "is_city_mismatch": pd.to_numeric(_pick_col(raw_df, ["is_city_mismatch"], 0), errors="coerce").fillna(0).astype(int),
            "cust_avg_amount": avg_amt,
            "amount_to_avg_ratio": amt / avg_amt,
            "amount_zscore": (amt - avg_amt) / std_amt,
            "cust_total_txns": 25,
            "txn_type": _pick_col(raw_df, ["txn_type", "type"], "Purchase").astype(str),
            "channel_name": _pick_col(raw_df, ["channel_name", "channel"], "Online").astype(str),
            "merchant_category": _pick_col(raw_df, ["merchant_category", "category"], "N/A").astype(str),
        })
        return prepared, True
    except Exception:
        return None, False


def generate_simulated_batch(n: int = 20) -> pd.DataFrame:
    """توليد دفعة معاملات محاكاة للعرض الأونلاين أو عند توقف SQL Server."""
    rng = np.random.default_rng()
    amounts = np.where(
        rng.random(n) < 0.80,
        np.round(rng.uniform(100, 4000, n), 2),
        np.round(rng.uniform(65000, 350000, n), 2),
    )
    cust_avg = np.round(rng.uniform(800, 3500, n), 2)
    cust_std = np.maximum(cust_avg * 0.4, 1.0)
    hours = rng.integers(0, 24, size=n)
    mismatch = rng.choice([0, 1], size=n, p=[0.80, 0.20])
    weekend = rng.choice([0, 1], size=n, p=[0.70, 0.30])

    return pd.DataFrame({
        "txn_id": rng.integers(2000000, 2999999, size=n),
        "amount": amounts,
        "txn_hour": hours,
        "balance_after": np.round(rng.uniform(100, 50000, n), 2),
        "is_weekend": weekend,
        "is_city_mismatch": mismatch,
        "cust_avg_amount": cust_avg,
        "amount_to_avg_ratio": amounts / cust_avg,
        "amount_zscore": (amounts - cust_avg) / cust_std,
        "cust_total_txns": rng.integers(5, 150, size=n),
        "txn_type": rng.choice(TXN_TYPES, size=n),
        "channel_name": rng.choice(CHANNELS, size=n),
        "merchant_category": rng.choice(CATEGORIES, size=n),
    })


st.title("🤖 Live AI Fraud Detection Application")
st.caption("Powered by XGBoost trained on BankDW Gold Schema (2M+ Transactions)")

if not os.path.exists(MODEL_PATH):
    st.error("ملف `fraud_model.joblib` غير موجود بجانب التطبيق. تأكد من رفعه مع الكود على GitHub.")
    st.stop()

model = load_model()

tab_sim, tab_live = st.tabs(["🧪 Interactive AI Predictor", "⚡ Live Stream Scoring"])

# --- TAB 1: INTERACTIVE SIMULATOR ---
with tab_sim:
    st.subheader("اختبر أي معاملة بنكية واحصل على قرار الـ AI فوراً")
    col_in, col_out = st.columns([1.2, 1])

    with col_in:
        amount = st.number_input("قيمة المعاملة (Amount)", min_value=1.0, value=150000.0, step=1000.0)
        cust_avg = st.number_input("متوسط صرف العميل المعتاد (Customer Avg)", min_value=1.0, value=2500.0, step=100.0)
        txn_hour = st.slider("ساعة المعاملة (0 - 23)", 0, 23, 3)
        balance_after = st.number_input("الرصيد بعد المعاملة (Balance After)", min_value=0.0, value=500.0)
        txn_type = st.selectbox("نوع المعاملة", TXN_TYPES)
        channel_name = st.selectbox("قناة الدفع", CHANNELS)
        merchant_cat = st.selectbox("فئة التاجر", CATEGORIES)
        c1, c2 = st.columns(2)
        is_city_mismatch = 1 if c1.checkbox("المدينة مختلفة عن مدينة العميل", value=True) else 0
        is_weekend = 1 if c2.checkbox("عطلة نهاية الأسبوع (Weekend)", value=False) else 0

        predict_btn = st.button("🚀 تحليل المعاملة الآن", type="primary", use_container_width=True)

    with col_out:
        if predict_btn:
            cust_std = max(cust_avg * 0.4, 1.0)
            row = pd.DataFrame([{
                "amount": amount,
                "txn_hour": txn_hour,
                "balance_after": balance_after,
                "is_weekend": is_weekend,
                "is_city_mismatch": is_city_mismatch,
                "cust_avg_amount": cust_avg,
                "amount_to_avg_ratio": amount / cust_avg,
                "amount_zscore": (amount - cust_avg) / cust_std,
                "cust_total_txns": 25,
                "txn_type": txn_type,
                "channel_name": channel_name,
                "merchant_category": merchant_cat,
            }])
            prob = float(model.predict_proba(row)[0][1])
            pct = round(prob * 100, 2)
            decision = "BLOCK" if prob >= 0.75 else ("FLAG_FOR_REVIEW" if prob >= 0.40 else "APPROVE")
            color = "#DC2626" if prob >= 0.75 else ("#E66C37" if prob >= 0.40 else "#01B8AA")

            fig = go.Figure(go.Indicator(
                mode="gauge+number",
                value=pct,
                number={"suffix": "%"},
                title={"text": f"Fraud Risk ({decision})"},
                gauge={
                    "axis": {"range": [0, 100]},
                    "bar": {"color": color},
                    "steps": [
                        {"range": [0, 40], "color": "#DCFCE7"},
                        {"range": [40, 75], "color": "#FEF3C7"},
                        {"range": [75, 100], "color": "#FEE2E2"},
                    ],
                },
            ))
            fig.update_layout(height=320, margin=dict(l=20, r=20, t=50, b=10))
            st.plotly_chart(fig, use_container_width=True)
            st.info(f"**القرار النهائي:** `{decision}` | **احتمالية الاحتيال:** `{pct}%`")

# --- TAB 2: HYBRID LIVE STREAM SCORING ---
with tab_live:
    c_ctrl1, c_ctrl2, c_ctrl3 = st.columns([1.2, 1.2, 1.6])
    source_mode = c_ctrl1.selectbox("مصدر البث", ["تلقائي (Auto)", "محاكاة (Simulation)"])
    auto_live = c_ctrl2.toggle("🔴 تشغيل البث الحي (Auto-Refresh)", value=False)
    sec = c_ctrl3.slider("معدل التحديث (ثانية)", 2, 15, 4)

    batch, is_real_db = (None, False)
    if source_mode == "تلقائي (Auto)":
        batch, is_real_db = fetch_real_kafka_batch(20)

    if is_real_db and batch is not None:
        st.success("🟢 Live Mode: متصل مباشرة بـ Kafka / SQL Server (`BankDB.dbo.transactions`)")
    else:
        batch = generate_simulated_batch(20)
        st.info("☁️ Simulation Mode: بث معاملات محاكاة (تلقائي على السحابة أو عند إغلاق SQL Server)")

    probs = model.predict_proba(batch[FEATURE_COLS])[:, 1]
    batch["fraud_prob_%"] = np.round(probs * 100, 2)
    batch["decision"] = np.where(probs >= 0.75, "🚫 BLOCK", np.where(probs >= 0.40, "⚠️ REVIEW", "✅ APPROVE"))

    # ترتيب الجدول عشان حالات الـ BLOCK و REVIEW تظهر فوق أول حاجة
    batch = batch.sort_values("fraud_prob_%", ascending=False).reset_index(drop=True)

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("معاملات الدفعة", len(batch))
    m2.metric("🚫 BLOCK", int((probs >= 0.75).sum()))
    m3.metric("⚠️ REVIEW", int(((probs >= 0.40) & (probs < 0.75)).sum()))
    m4.metric("متوسط الخطورة", f"{batch['fraud_prob_%'].mean():.2f}%")

    show_cols = [
        "txn_id", "amount", "txn_type", "channel_name", "merchant_category",
        "txn_hour", "is_city_mismatch", "fraud_prob_%", "decision",
    ]
    st.dataframe(batch[show_cols], use_container_width=True, height=420, hide_index=True)

    if auto_live:
        time.sleep(sec)
        st.rerun()