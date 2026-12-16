# 🏦 End-to-End Retail Banking Data Engineering & Real-Time Fraud Detection Platform

![Python](https://img.shields.io/badge/Python-3.10+-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![SQL Server](https://img.shields.io/badge/Microsoft%20SQL%20Server-CC2927?style=for-the-badge&logo=microsoftsqlserver&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![XGBoost](https://img.shields.io/badge/XGBoost-ML-orange?style=for-the-badge)
![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)

An end-to-end data engineering and machine learning platform built as a graduation project for the **Digital Egypt Pioneers Initiative (DEPI) — Data Engineering Track**. The system combines **real-time stream processing (Apache Kafka)**, **scheduled incremental batch ETL (Apache Airflow)**, a **Medallion Star Schema Data Warehouse (SQL Server)**, **XGBoost AI fraud scoring**, **Streamlit live monitoring**, and **Power BI analytics** across **2M+ retail banking transactions**.

---

## 🏗️ System Architecture (Hybrid Lambda + Medallion)

```text
[live_producer.py / Streamlit UI]
                │
                ▼
      (Topic: bank_transactions)
                │
                ▼
         [consumer.py]  ───────► (Topic: fraud_alerts) ──► [Kafka UI / Streamlit Monitor]
                │
                ▼
   [SQL Server OLTP: BankDB]
     (dbo.transactions / dbo.alerts)
                │
                ▼  (Apache Airflow — Incremental Batch ETL)
   [SQL Server DWH: BankDW]
     Bronze ──► Silver (Cleaned & Validated) ──► Gold (Star Schema)
                                                        │
                              ┌─────────────────────────┴─────────────────────────┐
                              ▼                                                   ▼
                  [XGBoost Fraud Model]                                  [Power BI Analytics]
                  (fraud_model.joblib)
                              │
                              ▼
                  [Streamlit Live Serving App]
            (ai_live_app.py — APPROVE / REVIEW / BLOCK)
```

---

## ✨ Key Features & Components

### 1. ⚡ Real-Time Streaming & Fraud Rules (`Speed Layer`)
* **Containerized Kafka Stack (`airflow/kafka/docker-compose.yml`):** Runs Apache Kafka and Kafka UI (`port 8085`) independently from Airflow, configured with `bank_transactions` (3 partitions) and `fraud_alerts` (1 partition).
* **Live Transaction Producer (`live_producer.py`):** Pulls real account and merchant IDs from `BankDB` to generate realistic banking events in UTF-8 JSON format, alongside manual transaction publishing via Streamlit.
* **Multi-Role Consumer (`consumer.py`):**
  * **Validates** incoming transactions using cached in-memory lookups (`account_id`, `merchant_id`, customer home city).
  * **Writes atomically** into `BankDB.dbo.transactions` and `BankDB.dbo.alerts` before committing Kafka offsets.
  * **Evaluates 3 real-time fraud rules:**
    * `LARGE_AMOUNT`: Medium alert ($\ge$ 15,000 EGP) | High alert ($\ge$ 40,000 EGP).
    * `UNUSUAL_CITY`: Transaction city differs from the account holder's registered home city.
    * `RAPID_SEQUENCE`: $\ge$ 3 transactions for the same account within a 60-second sliding window (`deque`).
  * **Publishes** detected alerts immediately to the `fraud_alerts` Kafka topic.

### 2. 🔄 Batch ETL & Medallion Data Warehouse (`BankDW`)
* **Operational Database (`BankDB.sql`):** Normalized OLTP schema for customers, accounts, merchants, transactions, and alerts.
* **Data Warehouse (`BankDW.sql`):** Multi-layered Medallion Architecture scaling across **2M+ historical records**:
  * **Bronze:** Raw ingested tables from `BankDB`.
  * **Silver:** Cleaned, deduplicated, and validated data synced incrementally via Apache Airflow DAGs (`airflow/dags`).
  * **Gold:** Analytical **Star Schema** (`fact_transactions`, `fact_alerts`, `dim_customer`, `dim_account`, `dim_merchant`, `dim_channel`, `dim_date`).

### 3. 🤖 AI Fraud Scoring & Interactive Monitoring
* **XGBoost Model (`fraud_model.joblib`):** Trained on labeled `BankDW` Gold data using a time-based 80/20 split, `200 trees`, `max_depth=5`, and `scale_pos_weight` for class imbalance, evaluated with **Precision, Recall, ROC-AUC, and PR-AUC**.
* **Streamlit Applications (`ai_live_app.py`, `streamlit_app.py`, `dashboard.py`):** Supports hybrid live Kafka/SQL Server monitoring and cloud simulation mode, providing real-time fraud probability (`0–100%`) and 3-tier automated decisions (**`APPROVE`**, **`REVIEW`**, **`BLOCK`**).
* **Power BI Analytics:** Executive dashboards connected to `BankDW` Gold layer for KPIs, channel performance, and fraud trend reporting.

---

## 📁 Repository Structure

```text
banking-data-engineering-platform/
├── airflow/
│   ├── config/                         # Airflow configuration files
│   ├── dags/                           # Incremental & Medallion ETL DAGs
│   ├── kafka/
│   │   ├── sql/                        # Streaming & alert SQL helper scripts
│   │   ├── streaming/
│   │   │   ├── Dockerfile              # Container image for Kafka consumer
│   │   │   ├── common.py               # Shared DB & Kafka helpers
│   │   │   ├── live_producer.py        # Live banking event simulator
│   │   │   ├── consumer.py             # Kafka consumer, DB writer & fraud rules engine
│   │   │   ├── ai_live_app.py          # Hybrid live & cloud simulation AI fraud app
│   │   │   ├── streamlit_app.py        # Interactive Streamlit monitoring app
│   │   │   ├── dashboard.py            # Live KPI & alerts dashboard
│   │   │   ├── fraud_model.joblib      # Serialized XGBoost fraud detection pipeline
│   │   │   ├── requirements.txt        # Streamlit & AI dependencies
│   │   │   └── requirements-consumer.txt
│   │   ├── README.md                   # Kafka module documentation
│   │   └── docker-compose.yml          # Kafka broker, Kafka UI & consumer stack
│   ├── Dockerfile                      # Custom Airflow Docker image
│   └── docker-compose.yaml             # Airflow orchestration stack
├── data/                               # Data generation & source datasets
├── BankDB.sql                          # Operational OLTP database schema (SQL Server)
├── BankDW.sql                          # Medallion Data Warehouse & Star Schema scripts
└── README.md                           # Main project documentation
```

---

## 🚀 Getting Started

### Prerequisites
* Docker & Docker Compose
* Microsoft SQL Server & SSMS
* Python 3.10+

### Quick Setup
1. **Initialize Databases:** Execute `BankDB.sql` and `BankDW.sql` in SQL Server Management Studio (SSMS).
2. **Start Apache Airflow (Batch ETL):**
   ```bash
   cd airflow
   docker compose up -d
   ```
3. **Start Apache Kafka & Consumer (Real-Time Streaming):**
   ```bash
   cd airflow/kafka
   docker compose up -d
   ```
   Open **Kafka UI** at `http://localhost:8085`.
4. **Run the Live Producer & AI Streamlit App:**
   ```bash
   cd airflow/kafka/streaming
   pip install -r requirements.txt
   python live_producer.py
   streamlit run ai_live_app.py
   ```

---

## 👥 Project Team

Developed as part of the **Digital Egypt Pioneers Initiative (DEPI)**, sponsored by the **Ministry of Communications and Information Technology (MCIT)** and delivered by **eYouth**.

* **Youssef Waled**
* **Abdelrahman Elmleigy**
* **Hassan Tarek**
* **Hesham Ahmed**
* **Mazen Sayed**
