/* Run once in SSMS AFTER seed_bronze_db has loaded history, BEFORE starting the consumer. Safe to rerun. */
USE BankDB;
GO

/* 1) The consumer relies on IDENTITY txn_id / alert_id (OUTPUT INSERTED.*). Both rows must appear here. */
SELECT OBJECT_NAME(object_id) AS table_name, name AS column_name, seed_value, last_value
FROM sys.identity_columns
WHERE OBJECT_NAME(object_id) IN ('transactions', 'alerts');
GO

/* 2) Bulk-loading history with explicit IDs can leave the identity counter behind MAX(id).
      CHECKIDENT with no reseed value moves it up to MAX(id) only when it is lower. */
DBCC CHECKIDENT ('dbo.transactions');
DBCC CHECKIDENT ('dbo.alerts');
GO

/* 3) CHECK constraints that could reject streamed values (type / channel / status / rule_name / severity) */
SELECT OBJECT_NAME(parent_object_id) AS table_name, name, definition
FROM sys.check_constraints
WHERE OBJECT_NAME(parent_object_id) IN ('transactions', 'alerts');
GO

/* 4) Values already used by historical data – streamed values should match these spellings */
SELECT type, channel, status, COUNT(*) AS rows_count
FROM dbo.transactions
GROUP BY type, channel, status
ORDER BY rows_count DESC;

SELECT rule_name, severity, COUNT(*) AS rows_count
FROM dbo.alerts
GROUP BY rule_name, severity;
GO

/* 5) After streaming for a few minutes: live rows in Bronze vs Silver (Airflow runs every 5 min) */
SELECT TOP 20 * FROM BankDB.dbo.transactions ORDER BY txn_id DESC;
SELECT TOP 20 * FROM BankDB.dbo.alerts       ORDER BY alert_id DESC;

SELECT
    (SELECT MAX(txn_id) FROM BankDB.dbo.transactions)    AS bronze_max_txn_id,
    (SELECT MAX(txn_id) FROM BankDW.silver.transactions) AS silver_max_txn_id,
    (SELECT MAX(txn_key) FROM BankDW.gold.fact_transactions) AS gold_max_txn_key;
GO
