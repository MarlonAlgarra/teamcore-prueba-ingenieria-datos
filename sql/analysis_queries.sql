-- ============================================================
-- RESUMEN DIARIO POR ESTADO Y TIPO DE TRANSACCIÓN
-- ============================================================

CREATE OR REPLACE VIEW transactions_summary_daily AS
SELECT
    DATE(timestamp) AS date,
    status,
    transaction_type,
    COUNT(*) AS total_transactions,
    SUM(amount) AS total_amount,
    AVG(amount) AS avg_amount,
    AVG(response_time_ms) AS avg_response_time_ms
FROM transactions
GROUP BY DATE(timestamp), status, transaction_type
ORDER BY DATE(timestamp);


-- ============================================================
-- DETECTAR CUENTAS CON >3 TRANSACCIONES FALLIDAS EN 7 DÍAS
-- ============================================================

CREATE OR REPLACE VIEW failed_accounts_last_7_days AS
SELECT
    account_id,
    COUNT(*) AS failed_count
FROM transactions
WHERE status = 'declined'
  AND timestamp >= NOW() - INTERVAL '7 days'
GROUP BY account_id
HAVING COUNT(*) > 3
ORDER BY failed_count DESC;


-- ============================================================
-- DETECCIÓN DE ANOMALÍAS DIARIAS POR VOLUMEN DE TRANSACCIONES
-- ============================================================

CREATE OR REPLACE VIEW daily_transaction_anomalies AS
WITH DailyTotals AS (
    SELECT
        date,
        SUM(total_transactions) AS daily_transactions
    FROM
        transactions_summary_daily
    GROUP BY
        date
    ORDER BY
        date
)
SELECT
    date,
    daily_transactions,
    AVG(daily_transactions) OVER (
        ORDER BY date
        ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
    ) AS avg_7_days_prior,
    daily_transactions - AVG(daily_transactions) OVER (
        ORDER BY date
        ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
    ) AS difference_vs_avg,
    ROUND(
        (daily_transactions * 100.0 / NULLIF(
            AVG(daily_transactions) OVER (
                ORDER BY date
                ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
            ), 0)
        ) - 100.0,
        2
    ) AS percent_change_vs_avg
FROM
    DailyTotals
ORDER BY
    date DESC;


-- ============================================================
-- ÍNDICES RECOMENDADOS PARA RENDIMIENTO
-- ============================================================

CREATE INDEX IF NOT EXISTS idx_transactions_account_id ON transactions(account_id);
CREATE INDEX IF NOT EXISTS idx_transactions_timestamp ON transactions(timestamp);
CREATE INDEX IF NOT EXISTS idx_transactions_account_ts ON transactions(account_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_transactions_country_city ON transactions(country, city);


-- ============================================================
-- CONSTRAINTS Y TRIGGERS DE INTEGRIDAD
-- ============================================================

-- Evitar duplicados de transaction_id
ALTER TABLE transactions
ADD CONSTRAINT IF NOT EXISTS transactions_unique_id UNIQUE (transaction_id);


-- Trigger para validar montos y tiempos fuera de rango
CREATE OR REPLACE FUNCTION validate_transaction_constraints()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.amount < 0 THEN
        RAISE EXCEPTION 'Monto negativo no permitido: %', NEW.amount;
    END IF;

    IF NEW.response_time_ms < 0 THEN
        RAISE EXCEPTION 'Tiempo de respuesta negativo no permitido: %', NEW.response_time_ms;
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_validate_transaction ON transactions;
CREATE TRIGGER trg_validate_transaction
BEFORE INSERT OR UPDATE ON transactions
FOR EACH ROW
EXECUTE FUNCTION validate_transaction_constraints();


-- ============================================================
-- PARTICIÓN LÓGICA (EJEMPLO)
-- ============================================================

CREATE TABLE transactions_partitioned (
    transaction_id VARCHAR PRIMARY KEY,
    account_id VARCHAR,
    amount NUMERIC,
    currency VARCHAR(10),
    timestamp TIMESTAMP,
    transaction_type VARCHAR(50),
    status VARCHAR(20),
    merchant_id VARCHAR,
    merchant_category VARCHAR,
    country VARCHAR,
    city VARCHAR,
    latitude NUMERIC,
    longitude NUMERIC,
    card_type VARCHAR(20),
    response_time_ms INTEGER
) PARTITION BY RANGE (timestamp);

CREATE TABLE transactions_2025_01 PARTITION OF transactions_partitioned
    FOR VALUES FROM ('2025-01-01') TO ('2025-02-01');
