import os
import time
import pandas as pd
import plotly.express as px
import pymssql
import streamlit as st

# ==========================================================
# 1. CONFIGURATION & BACKGROUND SQL CREDENTIALS
# ==========================================================
st.set_page_config(
    page_title="BankDW | Executive Banking BI",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

# عدّل الباسورد هنا مرة واحدة فقط لو مختلف عن airflow123
SQL_HOST = os.getenv("BANK_SQL_HOST", "localhost")
SQL_PORT = int(os.getenv("BANK_SQL_PORT", "1433"))
SQL_USER = os.getenv("BANK_SQL_USER", "airflow_user")
SQL_PASSWORD = os.getenv("BANK_SQL_PASSWORD", "airflow123")

PBI_COLORS = ["#118DFF", "#12239E", "#E66C37", "#01B8AA", "#D9B300", "#744EC2", "#E044A7", "#6B007B"]

# ==========================================================
# 2. POWER BI CUSTOM CSS
# ==========================================================
st.markdown(
    """
    <style>
        .stApp { background-color: #F3F4F6; }
        .pbi-header {
            background: linear-gradient(90deg, #0F172A 0%, #1E293B 100%);
            padding: 16px 24px;
            border-radius: 10px;
            border-bottom: 4px solid #F2C811;
            color: white;
            margin-bottom: 16px;
            display: flex;
            justify-content: space-between;
            align-items: center;
        }
        .pbi-header h1 { margin: 0; font-size: 22px; font-weight: 700; color: #FFFFFF; }
        .pbi-header p { margin: 4px 0 0 0; font-size: 12px; color: #CBD5E1; }
        .pbi-badge {
            background-color: #F2C811; color: #0F172A;
            padding: 5px 12px; border-radius: 20px; font-weight: 700; font-size: 12px;
        }
        .guest-card {
            background-color: #FFFFFF; padding: 36px 32px; border-radius: 14px;
            box-shadow: 0 8px 24px rgba(15, 23, 42, 0.08);
            border-top: 5px solid #F2C811; text-align: center; margin-top: 40px;
        }
        .guest-card h2 { margin: 0 0 8px 0; color: #0F172A; font-size: 25px; }
        .guest-card p { color: #64748B; font-size: 13px; margin-bottom: 16px; }
        .kpi-card {
            background-color: #FFFFFF; padding: 14px 16px; border-radius: 8px;
            box-shadow: 0 1px 4px rgba(0, 0, 0, 0.07);
            border-top: 4px solid #118DFF; margin-bottom: 10px;
        }
        .kpi-title { font-size: 11px; font-weight: 700; color: #64748B; text-transform: uppercase; margin-bottom: 5px; }
        .kpi-value { font-size: 23px; font-weight: 800; color: #0F172A; line-height: 1.15; }
        .kpi-sub { font-size: 11px; color: #64748B; margin-top: 5px; }
        .pbi-card-title {
            font-size: 14px; font-weight: 700; color: #1E293B;
            margin-bottom: 8px; padding-left: 8px; border-left: 4px solid #118DFF;
        }
        .stTabs [data-baseweb="tab-list"] {
            gap: 6px; background-color: #FFFFFF; padding: 6px 10px;
            border-radius: 8px; box-shadow: 0 1px 3px rgba(0,0,0,0.06);
        }
        .stTabs [data-baseweb="tab"] { border-radius: 6px; padding: 8px 14px; font-weight: 600; font-size: 13px; }
        .stTabs [aria-selected="true"] { background-color: #118DFF !important; color: white !important; }
    </style>
    """,
    unsafe_allow_html=True,
)

# ==========================================================
# 3. GUEST MODE GATE
# ==========================================================
if "is_guest" not in st.session_state:
    st.session_state["is_guest"] = False

if not st.session_state["is_guest"]:
    _, center_col, _ = st.columns([1, 1.4, 1])
    with center_col:
        st.markdown(
            """
            <div class="guest-card">
                <h2>📊 Retail Banking Executive BI</h2>
                <p>BankDW Star Schema (Gold) • Kafka Live Stream (Bronze) • Airflow ETL (Silver)</p>
                <p style="font-size:12px; color:#94A3B8;">PII Protection Enabled: National IDs are masked in Guest Mode</p>
            </div>
            """,
            unsafe_allow_html=True,
        )
        st.write("")
        if st.button("👤 Continue as Guest", type="primary", use_container_width=True):
            st.session_state["is_guest"] = True
            st.rerun()
    st.stop()


# ==========================================================
# 4. HELPER FUNCTIONS & CACHED SQL QUERIES
# ==========================================================
def kpi_card(title: str, value: str, subtitle: str = "", accent: str = "#118DFF"):
    st.markdown(
        f"""
        <div class="kpi-card" style="border-top-color: {accent};">
            <div class="kpi-title">{title}</div>
            <div class="kpi-value">{value}</div>
            <div class="kpi-sub">{subtitle}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def style_fig(fig, height=330):
    fig.update_layout(
        height=height,
        paper_bgcolor="#FFFFFF",
        plot_bgcolor="#FFFFFF",
        margin=dict(l=14, r=14, t=30, b=14),
        font=dict(family="Segoe UI, sans-serif", size=12, color="#1E293B"),
        legend=dict(orientation="h", yanchor="bottom", y=-0.25, xanchor="center", x=0.5),
    )
    fig.update_xaxes(showgrid=False, linecolor="#E2E8F0")
    fig.update_yaxes(showgrid=True, gridcolor="#F1F5F9", zeroline=False)
    return fig


def get_conn(database: str = "BankDW"):
    return pymssql.connect(
        server=SQL_HOST,
        port=SQL_PORT,
        user=SQL_USER,
        password=SQL_PASSWORD,
        database=database,
        login_timeout=5,
        timeout=45,
    )


@st.cache_data(ttl=60, show_spinner=False)
def query_df(database: str, sql: str, params: tuple = ()) -> pd.DataFrame:
    conn = get_conn(database)
    try:
        if params:
            return pd.read_sql(sql, conn, params=params)
        return pd.read_sql(sql, conn)
    finally:
        conn.close()


@st.cache_data(ttl=300, show_spinner=False)
def load_filter_metadata():
    dates = query_df(
        "BankDW",
        """
        SELECT MIN(d.full_date) AS min_d, MAX(d.full_date) AS max_d
        FROM gold.fact_transactions ft
        JOIN gold.dim_date d ON ft.date_key = d.date_key
        """,
    )
    channels = query_df("BankDW", "SELECT DISTINCT channel_name FROM gold.dim_channel ORDER BY channel_name")["channel_name"].tolist()
    categories = query_df("BankDW", "SELECT DISTINCT category FROM gold.dim_merchant ORDER BY category")["category"].tolist()
    cities = query_df("BankDW", "SELECT DISTINCT city FROM gold.dim_branch WHERE city IS NOT NULL ORDER BY city")["city"].tolist()
    txn_types = query_df("BankDW", "SELECT DISTINCT txn_type FROM gold.fact_transactions ORDER BY txn_type")["txn_type"].tolist()
    txn_statuses = query_df("BankDW", "SELECT DISTINCT txn_status FROM gold.fact_transactions ORDER BY txn_status")["txn_status"].tolist()
    return dates.iloc[0]["min_d"], dates.iloc[0]["max_d"], channels, categories, cities, txn_types, txn_statuses


def build_txn_where(start_date, end_date, sel_channels, sel_categories, sel_cities, sel_types, sel_statuses):
    clauses = ["d.full_date >= %s", "d.full_date <= %s"]
    params = [str(start_date), str(end_date)]

    def add_in(col, values):
        if values:
            placeholders = ", ".join(["%s"] * len(values))
            clauses.append(f"{col} IN ({placeholders})")
            params.extend(values)

    add_in("ch.channel_name", sel_channels)
    add_in("m.category", sel_categories)
    add_in("b.city", sel_cities)
    add_in("ft.txn_type", sel_types)
    add_in("ft.txn_status", sel_statuses)

    return " AND ".join(clauses), tuple(params)


# ==========================================================
# 5. LOAD METADATA & SIDEBAR GLOBAL SLICERS
# ==========================================================
try:
    min_date, max_date, all_channels, all_categories, all_cities, all_types, all_statuses = load_filter_metadata()
except Exception as e:
    st.error(f"فشل الاتصال بـ BankDW. تأكد من تشغيل SQL Server وصحة SQL_PASSWORD في أعلى الملف.\n\nالتفاصيل: {e}")
    st.stop()

with st.sidebar:
    st.success("👤 Guest Mode (PII Masked)")
    if st.button("🚪 Exit Guest Mode", use_container_width=True):
        st.session_state["is_guest"] = False
        st.rerun()

    st.markdown("---")
    st.markdown("### 🎛️ الفلاتر العامة (Global Slicers)")
    date_range = st.date_input(
        "📅 نطاق التاريخ (Date Range)",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date,
    )
    if isinstance(date_range, tuple) and len(date_range) == 2:
        start_d, end_d = date_range
    else:
        start_d, end_d = min_date, max_date

    sel_channels = st.multiselect("💳 قناة الدفع (Channel)", all_channels, default=[])
    sel_categories = st.multiselect("🏷️ فئة التاجر (Category)", all_categories, default=[])
    sel_cities = st.multiselect("📍 المدينة / الفرع (City)", all_cities, default=[])
    sel_types = st.multiselect("🔁 نوع المعاملة (Txn Type)", all_types, default=[])
    sel_statuses = st.multiselect("✅ حالة المعاملة (Status)", all_statuses, default=[])

    st.markdown("---")
    auto_refresh = st.checkbox("⚡ Live Auto-Refresh", value=False)
    refresh_sec = st.slider("معدل التحديث (ثانية)", 10, 120, 30)
    if st.button("🔄 Refresh Cache", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

where_sql, where_params = build_txn_where(
    start_d, end_d, sel_channels, sel_categories, sel_cities, sel_types, sel_statuses
)

BASE_TXN_JOINS = """
FROM gold.fact_transactions ft
JOIN gold.dim_date d ON ft.date_key = d.date_key
JOIN gold.dim_channel ch ON ft.channel_key = ch.channel_key
JOIN gold.dim_merchant m ON ft.merchant_key = m.merchant_key
JOIN gold.dim_branch b ON ft.branch_key = b.branch_key
"""

# ==========================================================
# 6. HEADER & REPORT PAGES
# ==========================================================
st.markdown(
    f"""
    <div class="pbi-header">
        <div>
            <h1>📊 Retail Banking Executive Dashboard (BankDW Gold)</h1>
            <p>الفترة المختارة: {start_d} ➔ {end_d} • استعلامات مجمّعة مباشرة بدون Double Counting</p>
        </div>
        <div class="pbi-badge">POWER BI STYLE • GUEST</div>
    </div>
    """,
    unsafe_allow_html=True,
)

t_exec, t_cust, t_fin, t_merch, t_risk = st.tabs([
    "📊 Executive Overview",
    "👥 Customer Analytics",
    "💰 Financial & Loans",
    "🏪 Merchants & Activity",
    "🚨 Fraud Alerts & Pipeline",
])

# ==========================================================
# PAGE 1: EXECUTIVE OVERVIEW
# ==========================================================
with t_exec:
    exec_kpi = query_df(
        "BankDW",
        f"""
        SELECT
            COUNT(*) AS total_txns,
            ISNULL(SUM(ft.amount), 0) AS total_volume,
            ISNULL(AVG(ft.amount), 0) AS avg_txn,
            COUNT(DISTINCT ft.customer_key) AS active_customers,
            COUNT(DISTINCT ft.merchant_key) AS active_merchants
        {BASE_TXN_JOINS}
        WHERE {where_sql}
        """,
        where_params,
    ).iloc[0]

    loans_kpi = query_df(
        "BankDW",
        """
        SELECT COUNT(*) AS loan_cnt, ISNULL(SUM(fl.amount), 0) AS total_loans
        FROM gold.fact_loans fl
        JOIN gold.dim_date d ON fl.start_date_key = d.date_key
        WHERE d.full_date >= %s AND d.full_date <= %s
        """,
        (str(start_d), str(end_d)),
    ).iloc[0]

    alerts_kpi = query_df(
        "BankDW",
        """
        SELECT COUNT(*) AS alert_cnt
        FROM gold.fact_alerts fa
        JOIN gold.dim_date d ON fa.date_key = d.date_key
        WHERE d.full_date >= %s AND d.full_date <= %s
        """,
        (str(start_d), str(end_d)),
    ).iloc[0]

    k1, k2, k3, k4, k5, k6 = st.columns(6)
    with k1:
        kpi_card("Total Volume", f"{exec_kpi['total_volume']:,.0f}", "إجمالي حجم المعاملات", "#118DFF")
    with k2:
        kpi_card("Total Transactions", f"{int(exec_kpi['total_txns']):,}", "إجمالي عدد العمليات", "#12239E")
    with k3:
        kpi_card("Active Customers", f"{int(exec_kpi['active_customers']):,}", "العملاء النشطين بالفترة", "#01B8AA")
    with k4:
        kpi_card("Avg Txn Value", f"{exec_kpi['avg_txn']:,.2f}", "متوسط قيمة المعاملة", "#744EC2")
    with k5:
        kpi_card("Loans Issued", f"{loans_kpi['total_loans']:,.0f}", f"{int(loans_kpi['loan_cnt']):,} قرض", "#D9B300")
    with k6:
        kpi_card("Fraud Alerts", f"{int(alerts_kpi['alert_cnt']):,}", "تنبيهات المخاطر", "#DC2626")

    st.caption("ملاحظة دقة البيانات: لا يوجد عمود للتكلفة (Cost) أو المصروفات في BankDW، لذلك لا يتم احتساب Profit.")

    r1_l, r1_r = st.columns([1.6, 1])
    with r1_l:
        with st.container(border=True):
            st.markdown('<div class="pbi-card-title">📈 التطور الشهري لحجم المعاملات (Monthly Volume Trend)</div>', unsafe_allow_html=True)
            m_trend = query_df(
                "BankDW",
                f"""
                SELECT
                    d.calendar_year,
                    d.calendar_month,
                    CONCAT(d.calendar_year, '-', RIGHT('0' + CAST(d.calendar_month AS VARCHAR(2)), 2)) AS ym,
                    SUM(ft.amount) AS total_volume,
                    COUNT(*) AS txn_count
                {BASE_TXN_JOINS}
                WHERE {where_sql}
                GROUP BY d.calendar_year, d.calendar_month
                ORDER BY d.calendar_year, d.calendar_month
                """,
                where_params,
            )
            if not m_trend.empty:
                fig_m = px.area(m_trend, x="ym", y="total_volume", color_discrete_sequence=["#118DFF"])
                fig_m.update_traces(fillcolor="rgba(17,141,255,0.16)", line=dict(width=2.5))
                st.plotly_chart(style_fig(fig_m, 330), use_container_width=True)
            else:
                st.info("لا توجد بيانات في النطاق المحدد.")

    with r1_r:
        with st.container(border=True):
            st.markdown('<div class="pbi-card-title">💳 التوزيع حسب قناة الدفع (Channel Mix)</div>', unsafe_allow_html=True)
            ch_df = query_df(
                "BankDW",
                f"""
                SELECT ch.channel_name, SUM(ft.amount) AS total_volume, COUNT(*) AS txn_count
                {BASE_TXN_JOINS}
                WHERE {where_sql}
                GROUP BY ch.channel_name
                ORDER BY total_volume DESC
                """,
                where_params,
            )
            if not ch_df.empty:
                fig_ch = px.pie(ch_df, names="channel_name", values="total_volume", hole=0.55, color_discrete_sequence=PBI_COLORS)
                fig_ch.update_traces(textposition="inside", textinfo="percent+label")
                st.plotly_chart(style_fig(fig_ch, 330), use_container_width=True)

    r2_l, r2_r = st.columns(2)
    with r2_l:
        with st.container(border=True):
            st.markdown('<div class="pbi-card-title">🔁 حجم المعاملات حسب النوع (Transaction Type)</div>', unsafe_allow_html=True)
            tp_df = query_df(
                "BankDW",
                f"""
                SELECT ft.txn_type, SUM(ft.amount) AS total_volume, COUNT(*) AS txn_count
                {BASE_TXN_JOINS}
                WHERE {where_sql}
                GROUP BY ft.txn_type
                ORDER BY total_volume DESC
                """,
                where_params,
            )
            if not tp_df.empty:
                fig_tp = px.bar(tp_df, x="txn_type", y="total_volume", text_auto=".2s", color="txn_type", color_discrete_sequence=PBI_COLORS)
                fig_tp.update_layout(showlegend=False)
                st.plotly_chart(style_fig(fig_tp, 310), use_container_width=True)

    with r2_r:
        with st.container(border=True):
            st.markdown('<div class="pbi-card-title">🏙️ أعلى 10 مدن من حيث حجم المعاملات (Top Cities)</div>', unsafe_allow_html=True)
            ct_df = query_df(
                "BankDW",
                f"""
                SELECT TOP 10 ISNULL(b.city, N'غير محدد') AS city, SUM(ft.amount) AS total_volume, COUNT(*) AS txn_count
                {BASE_TXN_JOINS}
                WHERE {where_sql}
                GROUP BY b.city
                ORDER BY total_volume DESC
                """,
                where_params,
            )
            if not ct_df.empty:
                ct_df = ct_df.sort_values("total_volume", ascending=True)
                fig_ct = px.bar(ct_df, x="total_volume", y="city", orientation="h", text_auto=".2s", color_discrete_sequence=["#12239E"])
                st.plotly_chart(style_fig(fig_ct, 310), use_container_width=True)


# ==========================================================
# PAGE 2: CUSTOMER ANALYTICS (NO DOUBLE COUNTING + DRILL-THROUGH)
# ==========================================================
with t_cust:
    c_search_col, c_sort_col, c_limit_col = st.columns([2, 1.2, 0.8])
    cust_search = c_search_col.text_input("🔎 ابحث باسم العميل أو Customer ID:", placeholder="اكتب جزء من الاسم أو الرقم...")
    cust_sort = c_sort_col.selectbox("ترتيب العملاء حسب:", ["إجمالي المعاملات (Volume)", "عدد المعاملات (Frequency)", "إجمالي القروض (Loans)"])
    cust_limit = c_limit_col.selectbox("عدد الصفوف:", [50, 100, 250, 500], index=1)

    order_col_map = {
        "إجمالي المعاملات (Volume)": "t.total_volume DESC",
        "عدد المعاملات (Frequency)": "t.txn_count DESC",
        "إجمالي القروض (Loans)": "ISNULL(l.total_loans, 0) DESC",
    }

    search_clause = ""
    cust_params = list(where_params)
    if cust_search.strip():
        search_clause = "AND (c.name LIKE %s OR CAST(c.customer_id AS VARCHAR(20)) LIKE %s)"
        like_val = f"%{cust_search.strip()}%"
        cust_params.extend([like_val, like_val])

    # تجميع مستقل لكل جدول Fact في CTE منفصل لمنع Double Counting تماماً
    cust_df = query_df(
        "BankDW",
        f"""
        WITH TxnAgg AS (
            SELECT
                ft.customer_key,
                COUNT(*) AS txn_count,
                SUM(ft.amount) AS total_volume,
                AVG(ft.amount) AS avg_txn_value,
                MIN(d.full_date) AS first_txn_date,
                MAX(d.full_date) AS last_txn_date,
                NTILE(4) OVER (ORDER BY SUM(ft.amount) DESC) AS value_quartile
            {BASE_TXN_JOINS}
            WHERE {where_sql}
            GROUP BY ft.customer_key
        ),
        LoanAgg AS (
            SELECT customer_key, COUNT(*) AS loans_count, SUM(amount) AS total_loans
            FROM gold.fact_loans
            GROUP BY customer_key
        ),
        PayAgg AS (
            SELECT customer_key, SUM(amount) AS total_loan_payments
            FROM gold.fact_loan_payments
            GROUP BY customer_key
        )
        SELECT TOP {int(cust_limit)}
            c.customer_id,
            c.name AS customer_name,
            '**********' + RIGHT(c.national_id, 4) AS masked_national_id,
            ISNULL(c.city, N'غير محدد') AS city,
            ISNULL(c.age_group, N'غير محدد') AS age_group,
            CASE t.value_quartile
                WHEN 1 THEN 'VIP (Top 25%)'
                WHEN 2 THEN 'High'
                WHEN 3 THEN 'Medium'
                ELSE 'Low'
            END AS segment,
            t.txn_count,
            ROUND(t.total_volume, 2) AS total_volume,
            ROUND(t.avg_txn_value, 2) AS avg_txn_value,
            t.first_txn_date,
            t.last_txn_date,
            ISNULL(l.total_loans, 0) AS total_loans,
            ISNULL(p.total_loan_payments, 0) AS total_loan_payments,
            CASE
                WHEN ISNULL(l.total_loans, 0) - ISNULL(p.total_loan_payments, 0) > 0
                THEN ISNULL(l.total_loans, 0) - ISNULL(p.total_loan_payments, 0)
                ELSE 0
            END AS est_principal_remaining
        FROM TxnAgg t
        JOIN gold.dim_customer c ON t.customer_key = c.customer_key
        LEFT JOIN LoanAgg l ON t.customer_key = l.customer_key
        LEFT JOIN PayAgg p ON t.customer_key = p.customer_key
        WHERE 1=1 {search_clause}
        ORDER BY {order_col_map[cust_sort]}
        """,
        tuple(cust_params),
    )

    seg_df = query_df(
        "BankDW",
        f"""
        WITH TxnAgg AS (
            SELECT ft.customer_key, SUM(ft.amount) AS total_volume, NTILE(4) OVER (ORDER BY SUM(ft.amount) DESC) AS q
            {BASE_TXN_JOINS}
            WHERE {where_sql}
            GROUP BY ft.customer_key
        )
        SELECT
            CASE q WHEN 1 THEN 'VIP (Top 25%)' WHEN 2 THEN 'High' WHEN 3 THEN 'Medium' ELSE 'Low' END AS segment,
            COUNT(*) AS customers_count,
            SUM(total_volume) AS segment_volume
        FROM TxnAgg
        GROUP BY q
        ORDER BY q
        """,
        where_params,
    )

    sc1, sc2 = st.columns([1, 1.4])
    with sc1:
        with st.container(border=True):
            st.markdown('<div class="pbi-card-title">🎯 تصنيف العملاء حسب قيمة التعاملات (Segmentation)</div>', unsafe_allow_html=True)
            if not seg_df.empty:
                fig_seg = px.pie(seg_df, names="segment", values="segment_volume", hole=0.5, color_discrete_sequence=PBI_COLORS)
                fig_seg.update_traces(textposition="inside", textinfo="percent+label")
                st.plotly_chart(style_fig(fig_seg, 310), use_container_width=True)

    with sc2:
        with st.container(border=True):
            st.markdown('<div class="pbi-card-title">🏆 أفضل 10 عملاء من حيث حجم التعاملات</div>', unsafe_allow_html=True)
            if not cust_df.empty:
                top10_c = cust_df.head(10).sort_values("total_volume", ascending=True)
                fig_tc = px.bar(top10_c, x="total_volume", y="customer_name", orientation="h", text_auto=".2s", color_discrete_sequence=["#118DFF"])
                st.plotly_chart(style_fig(fig_tc, 310), use_container_width=True)

    with st.container(border=True):
        hc1, hc2 = st.columns([2.5, 1])
        hc1.markdown('<div class="pbi-card-title">📋 جدول العملاء التفصيلي (PII Masked • قابل للفرز والتصدير)</div>', unsafe_allow_html=True)
        if not cust_df.empty:
            hc2.download_button(
                "⬇️ Export Customers CSV",
                data=cust_df.to_csv(index=False).encode("utf-8-sig"),
                file_name="bankdw_customers_analytics.csv",
                mime="text/csv",
                use_container_width=True,
            )
            st.dataframe(cust_df, use_container_width=True, height=340, hide_index=True)
            st.caption("est_principal_remaining = أصل القرض مطروحاً منه إجمالي المدفوعات المسجلة (تقدير لا يشمل الفائدة المتراكمة).")
        else:
            st.info("لا يوجد عملاء مطابقون للبحث.")

    # --- Customer Drill-Through ---
    if not cust_df.empty:
        with st.container(border=True):
            st.markdown('<div class="pbi-card-title">🔍 Drill-Through: ملف تفصيلي لعميل محدد</div>', unsafe_allow_html=True)
            cust_choices = [f"{r.customer_id} - {r.customer_name}" for r in cust_df.head(100).itertuples()]
            picked = st.selectbox("اختر عميلاً لعرض أكثر التجار والفئات تعاملاً وآخر معاملاته:", cust_choices)
            picked_id = int(picked.split(" - ", 1)[0])

            d_l, d_r = st.columns(2)
            with d_l:
                fav_merch = query_df(
                    "BankDW",
                    """
                    SELECT TOP 10 m.merchant_name, m.category, COUNT(*) AS txn_count, SUM(ft.amount) AS total_spent
                    FROM gold.fact_transactions ft
                    JOIN gold.dim_customer c ON ft.customer_key = c.customer_key
                    JOIN gold.dim_merchant m ON ft.merchant_key = m.merchant_key
                    WHERE c.customer_id = %s
                    GROUP BY m.merchant_name, m.category
                    ORDER BY total_spent DESC
                    """,
                    (picked_id,),
                )
                st.markdown("**أكثر التجار والفئات تعاملاً للعميل:**")
                st.dataframe(fav_merch, use_container_width=True, hide_index=True, height=240)

            with d_r:
                recent_txns = query_df(
                    "BankDW",
                    """
                    SELECT TOP 15 d.full_date, ft.txn_type, ch.channel_name, m.merchant_name, ft.amount, ft.txn_status
                    FROM gold.fact_transactions ft
                    JOIN gold.dim_customer c ON ft.customer_key = c.customer_key
                    JOIN gold.dim_date d ON ft.date_key = d.date_key
                    JOIN gold.dim_channel ch ON ft.channel_key = ch.channel_key
                    JOIN gold.dim_merchant m ON ft.merchant_key = m.merchant_key
                    WHERE c.customer_id = %s
                    ORDER BY ft.txn_time DESC
                    """,
                    (picked_id,),
                )
                st.markdown("**أحدث 15 معاملة للعميل:**")
                st.dataframe(recent_txns, use_container_width=True, hide_index=True, height=240)


# ==========================================================
# PAGE 3: FINANCIAL & LOANS ANALYTICS
# ==========================================================
with t_fin:
    loan_summary = query_df(
        "BankDW",
        """
        SELECT
            COUNT(*) AS total_loans_cnt,
            ISNULL(SUM(amount), 0) AS total_loans_amount,
            ISNULL(AVG(interest_rate), 0) AS avg_interest_rate,
            ISNULL(AVG(CAST(term_months AS FLOAT)), 0) AS avg_term
        FROM gold.fact_loans
        """,
    ).iloc[0]

    pay_summary = query_df(
        "BankDW",
        "SELECT COUNT(*) AS pay_cnt, ISNULL(SUM(amount), 0) AS total_payments FROM gold.fact_loan_payments",
    ).iloc[0]

    est_rem = max(0.0, float(loan_summary["total_loans_amount"]) - float(pay_summary["total_payments"]))

    f1, f2, f3, f4, f5 = st.columns(5)
    with f1:
        kpi_card("Total Txn Volume", f"{exec_kpi['total_volume']:,.0f}", "حجم المعاملات بالفترة", "#118DFF")
    with f2:
        kpi_card("Total Loans Issued", f"{loan_summary['total_loans_amount']:,.0f}", f"{int(loan_summary['total_loans_cnt']):,} قرض", "#12239E")
    with f3:
        kpi_card("Loan Payments Collected", f"{pay_summary['total_payments']:,.0f}", f"{int(pay_summary['pay_cnt']):,} دفعة", "#01B8AA")
    with f4:
        kpi_card("Est. Principal Remaining", f"{est_rem:,.0f}", "تقديري (بدون الفائدة المركبة)", "#E66C37")
    with f5:
        kpi_card("Avg Interest Rate", f"{loan_summary['avg_interest_rate']:.2f}%", f"متوسط المدة: {loan_summary['avg_term']:.0f} شهر", "#744EC2")

    # Yearly & MoM Growth
    fc1, fc2 = st.columns(2)
    with fc1:
        with st.container(border=True):
            st.markdown('<div class="pbi-card-title">📅 الإيراد/الحجم السنوي ونسبة النمو (Yearly & YoY Growth)</div>', unsafe_allow_html=True)
            yr_df = query_df(
                "BankDW",
                f"""
                SELECT d.calendar_year, SUM(ft.amount) AS yearly_volume, COUNT(*) AS txn_count
                {BASE_TXN_JOINS}
                WHERE {where_sql}
                GROUP BY d.calendar_year
                ORDER BY d.calendar_year
                """,
                where_params,
            )
            if not yr_df.empty:
                yr_df["YoY_Growth_%"] = yr_df["yearly_volume"].pct_change() * 100
                fig_yr = px.bar(yr_df, x="calendar_year", y="yearly_volume", text_auto=".2s", color_discrete_sequence=["#118DFF"])
                st.plotly_chart(style_fig(fig_yr, 280), use_container_width=True)
                st.dataframe(yr_df, use_container_width=True, hide_index=True)

    with fc2:
        with st.container(border=True):
            st.markdown('<div class="pbi-card-title">🏦 توزيع محفظة القروض حسب الحالة (Loan Status)</div>', unsafe_allow_html=True)
            ls_df = query_df(
                "BankDW",
                """
                SELECT loan_status, COUNT(*) AS loans_count, SUM(amount) AS total_amount, AVG(interest_rate) AS avg_rate
                FROM gold.fact_loans
                GROUP BY loan_status
                ORDER BY total_amount DESC
                """,
            )
            if not ls_df.empty:
                fig_ls = px.pie(ls_df, names="loan_status", values="total_amount", hole=0.5, color_discrete_sequence=PBI_COLORS)
                st.plotly_chart(style_fig(fig_ls, 280), use_container_width=True)
                st.dataframe(ls_df, use_container_width=True, hide_index=True)

    with st.container(border=True):
        st.markdown('<div class="pbi-card-title">📊 النمو الشهري (MoM Revenue/Volume Growth %)</div>', unsafe_allow_html=True)
        if not m_trend.empty:
            m_growth = m_trend.copy()
            m_growth["MoM_Growth_%"] = m_growth["total_volume"].pct_change() * 100
            fig_mom = px.bar(
                m_growth.dropna(subset=["MoM_Growth_%"]),
                x="ym",
                y="MoM_Growth_%",
                color=m_growth.dropna(subset=["MoM_Growth_%"])["MoM_Growth_%"] >= 0,
                color_discrete_map={True: "#01B8AA", False: "#DC2626"},
            )
            fig_mom.update_layout(showlegend=False)
            st.plotly_chart(style_fig(fig_mom, 280), use_container_width=True)


# ==========================================================
# PAGE 4: MERCHANTS & ACTIVITY (DRILL-DOWN & RANKINGS)
# ==========================================================
with t_merch:
    granularity = st.radio(
        "⏱️ مستوى التفصيل الزمني (Time Drill-Down):",
        ["يومي (Daily)", "أسبوعي (Weekly)", "شهري (Monthly)", "سنوي (Yearly)"],
        horizontal=True,
        index=2,
    )

    if granularity == "يومي (Daily)":
        period_expr = "d.full_date"
    elif granularity == "أسبوعي (Weekly)":
        period_expr = "CONCAT(d.calendar_year, '-W', RIGHT('0' + CAST(DATEPART(ISO_WEEK, d.full_date) AS VARCHAR(2)), 2))"
    elif granularity == "شهري (Monthly)":
        period_expr = "CONCAT(d.calendar_year, '-', RIGHT('0' + CAST(d.calendar_month AS VARCHAR(2)), 2))"
    else:
        period_expr = "CAST(d.calendar_year AS VARCHAR(4))"

    act_df = query_df(
        "BankDW",
        f"""
        SELECT {period_expr} AS period_label, COUNT(*) AS txn_count, SUM(ft.amount) AS total_volume
        {BASE_TXN_JOINS}
        WHERE {where_sql}
        GROUP BY {period_expr}
        ORDER BY {period_expr}
        """,
        where_params,
    )

    ma1, ma2 = st.columns([1.6, 1])
    with ma1:
        with st.container(border=True):
            st.markdown(f'<div class="pbi-card-title">📈 حركة المعاملات — {granularity}</div>', unsafe_allow_html=True)
            if not act_df.empty:
                fig_act = px.line(act_df, x="period_label", y="total_volume", markers=True, color_discrete_sequence=["#118DFF"])
                st.plotly_chart(style_fig(fig_act, 310), use_container_width=True)

    with ma2:
        with st.container(border=True):
            st.markdown('<div class="pbi-card-title">🕒 ساعات الذروة (Transactions by Hour)</div>', unsafe_allow_html=True)
            hr_df = query_df(
                "BankDW",
                f"""
                SELECT ft.txn_hour, COUNT(*) AS txn_count, SUM(ft.amount) AS total_volume
                {BASE_TXN_JOINS}
                WHERE {where_sql}
                GROUP BY ft.txn_hour
                ORDER BY ft.txn_hour
                """,
                where_params,
            )
            if not hr_df.empty:
                fig_hr = px.bar(hr_df, x="txn_hour", y="txn_count", color_discrete_sequence=["#E66C37"])
                st.plotly_chart(style_fig(fig_hr, 310), use_container_width=True)

    # Category & Merchant Rankings
    mc1, mc2 = st.columns(2)
    with mc1:
        with st.container(border=True):
            st.markdown('<div class="pbi-card-title">🏷️ الأداء حسب الفئة (Volume by Category)</div>', unsafe_allow_html=True)
            cat_df = query_df(
                "BankDW",
                f"""
                SELECT m.category, COUNT(*) AS txn_count, SUM(ft.amount) AS total_volume, AVG(ft.amount) AS avg_txn
                {BASE_TXN_JOINS}
                WHERE {where_sql}
                GROUP BY m.category
                ORDER BY total_volume DESC
                """,
                where_params,
            )
            if not cat_df.empty:
                fig_cat = px.bar(cat_df.head(12).sort_values("total_volume"), x="total_volume", y="category", orientation="h", text_auto=".2s", color_discrete_sequence=["#12239E"])
                st.plotly_chart(style_fig(fig_cat, 330), use_container_width=True)

    with mc2:
        with st.container(border=True):
            rank_mode = st.radio("ترتيب التجار:", ["🏆 الأعلى تحقيقاً للحجم (Top 15)", "📉 الأقل أداءً (Bottom 15)"], horizontal=True)
            order_dir = "DESC" if "الأعلى" in rank_mode else "ASC"
            m_rank = query_df(
                "BankDW",
                f"""
                SELECT TOP 15
                    m.merchant_id,
                    m.merchant_name,
                    m.category,
                    ISNULL(m.city, N'غير محدد') AS city,
                    COUNT(*) AS txn_count,
                    ROUND(SUM(ft.amount), 2) AS total_volume,
                    ROUND(AVG(ft.amount), 2) AS avg_txn
                {BASE_TXN_JOINS}
                WHERE {where_sql} AND m.merchant_id > 0
                GROUP BY m.merchant_id, m.merchant_name, m.category, m.city
                ORDER BY total_volume {order_dir}
                """,
                where_params,
            )
            st.dataframe(m_rank, use_container_width=True, height=300, hide_index=True)

    # Searchable Merchants Table
    with st.container(border=True):
        ms1, ms2 = st.columns([2, 1])
        m_search = ms1.text_input("🔎 ابحث باسم التاجر أو الفئة:", placeholder="مثال: Supermarket أو اسم تاجر...")
        m_params = list(where_params)
        m_clause = ""
        if m_search.strip():
            m_clause = "AND (m.merchant_name LIKE %s OR m.category LIKE %s)"
            m_params.extend([f"%{m_search.strip()}%", f"%{m_search.strip()}%"])

        merch_all = query_df(
            "BankDW",
            f"""
            SELECT TOP 200
                m.merchant_id, m.merchant_name, m.category, ISNULL(m.city, N'غير محدد') AS city,
                COUNT(*) AS txn_count, ROUND(SUM(ft.amount), 2) AS total_volume, ROUND(AVG(ft.amount), 2) AS avg_txn
            {BASE_TXN_JOINS}
            WHERE {where_sql} {m_clause}
            GROUP BY m.merchant_id, m.merchant_name, m.category, m.city
            ORDER BY total_volume DESC
            """,
            tuple(m_params),
        )
        if not merch_all.empty:
            ms2.write("")
            ms2.download_button(
                "⬇️ Export Merchants CSV",
                data=merch_all.to_csv(index=False).encode("utf-8-sig"),
                file_name="bankdw_merchants.csv",
                mime="text/csv",
                use_container_width=True,
            )
            st.dataframe(merch_all, use_container_width=True, height=280, hide_index=True)


# ==========================================================
# PAGE 5: FRAUD ALERTS & MEDALLION PIPELINE HEALTH
# ==========================================================
with t_risk:
    bronze_cnt = int(query_df("BankDB", "SELECT SUM(row_count) AS c FROM sys.dm_db_partition_stats WHERE object_id = OBJECT_ID('dbo.transactions') AND index_id IN (0, 1)").iloc[0]["c"])
    silver_cnt = int(query_df("BankDW", "SELECT SUM(row_count) AS c FROM sys.dm_db_partition_stats WHERE object_id = OBJECT_ID('silver.transactions') AND index_id IN (0, 1)").iloc[0]["c"])
    gold_cnt = int(query_df("BankDW", "SELECT SUM(row_count) AS c FROM sys.dm_db_partition_stats WHERE object_id = OBJECT_ID('gold.fact_transactions') AND index_id IN (0, 1)").iloc[0]["c"])
    rej_cnt = int(query_df("BankDW", "SELECT SUM(row_count) AS c FROM sys.dm_db_partition_stats WHERE object_id = OBJECT_ID('silver.rejected_rows') AND index_id IN (0, 1)").iloc[0]["c"])

    p1, p2, p3, p4, p5 = st.columns(5)
    with p1:
        kpi_card("🥉 Bronze (BankDB)", f"{bronze_cnt:,}", "dbo.transactions", "#CD7F32")
    with p2:
        kpi_card("🥈 Silver (Clean)", f"{silver_cnt:,}", "silver.transactions", "#64748B")
    with p3:
        kpi_card("🥇 Gold (Fact)", f"{gold_cnt:,}", f"فارق الترحيل: {silver_cnt - gold_cnt:,}", "#D9B300")
    with p4:
        kpi_card("🚫 Rejected Rows", f"{rej_cnt:,}", "silver.rejected_rows", "#DC2626")
    with p5:
        kpi_card("🚨 Fraud Alerts", f"{int(alerts_kpi['alert_cnt']):,}", "gold.fact_alerts (بالفترة)", "#E66C37")

    al_l, al_r = st.columns(2)
    with al_l:
        with st.container(border=True):
            st.markdown('<div class="pbi-card-title">🚨 التنبيهات حسب القاعدة والخطورة (Alerts by Rule & Severity)</div>', unsafe_allow_html=True)
            al_df = query_df(
                "BankDW",
                """
                SELECT fa.rule_name, fa.severity, COUNT(*) AS alerts_count
                FROM gold.fact_alerts fa
                JOIN gold.dim_date d ON fa.date_key = d.date_key
                WHERE d.full_date >= %s AND d.full_date <= %s
                GROUP BY fa.rule_name, fa.severity
                ORDER BY alerts_count DESC
                """,
                (str(start_d), str(end_d)),
            )
            if not al_df.empty:
                fig_al = px.bar(al_df, x="rule_name", y="alerts_count", color="severity", barmode="group", text_auto=True, color_discrete_sequence=["#DC2626", "#E66C37", "#D9B300"])
                st.plotly_chart(style_fig(fig_al, 300), use_container_width=True)
            else:
                st.info("لا توجد تنبيهات في الفترة المحددة.")

    with al_r:
        with st.container(border=True):
            st.markdown('<div class="pbi-card-title">🚫 أسباب رفض الصفوف في Silver (Data Quality Issues)</div>', unsafe_allow_html=True)
            rej_reasons = query_df(
                "BankDW",
                """
                SELECT TOP 10 source_table, reason, COUNT(*) AS rejected_count
                FROM silver.rejected_rows
                GROUP BY source_table, reason
                ORDER BY rejected_count DESC
                """,
            )
            st.dataframe(rej_reasons, use_container_width=True, height=300, hide_index=True)

    with st.container(border=True):
        st.markdown('<div class="pbi-card-title">⚡ أحدث 20 معاملة وصلت من Kafka (BankDB.dbo.transactions)</div>', unsafe_allow_html=True)
        live_df = query_df("BankDB", "SELECT TOP 20 * FROM dbo.transactions ORDER BY txn_id DESC")
        st.dataframe(live_df, use_container_width=True, height=280, hide_index=True)

if auto_refresh:
    time.sleep(refresh_sec)
    st.cache_data.clear()
    st.rerun()