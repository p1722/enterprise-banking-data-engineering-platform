-- Star schema for reporting. Customer history is Type 2; account/merchant
-- descriptive corrections use Type 1. Fact loads are idempotent by business ID.
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_sk BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id TEXT NOT NULL,
    customer_name TEXT NOT NULL,
    email TEXT,
    phone_number TEXT,
    city TEXT,
    state TEXT,
    customer_status TEXT NOT NULL,
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL DEFAULT DATE '9999-12-31',
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT ck_dim_customer_validity CHECK (valid_from <= valid_to)
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_customer_current ON dim_customer(customer_id) WHERE is_current;
CREATE INDEX IF NOT EXISTS ix_dim_customer_history ON dim_customer(customer_id, valid_from, valid_to);

CREATE TABLE IF NOT EXISTS dim_branch (
    branch_sk BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    branch_id TEXT NOT NULL UNIQUE,
    branch_name TEXT NOT NULL,
    branch_city TEXT NOT NULL,
    branch_state TEXT NOT NULL,
    branch_code TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_merchant (
    merchant_sk BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    merchant_id TEXT NOT NULL UNIQUE,
    merchant_name TEXT NOT NULL,
    merchant_category TEXT NOT NULL,
    merchant_location TEXT NOT NULL,
    merchant_status TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_account (
    account_sk BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id TEXT NOT NULL UNIQUE,
    customer_id TEXT NOT NULL,
    account_type TEXT NOT NULL,
    account_balance NUMERIC(18, 2) NOT NULL,
    account_opening_date DATE NOT NULL,
    branch_id TEXT NOT NULL,
    account_status TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE NOT NULL UNIQUE,
    year SMALLINT NOT NULL,
    quarter SMALLINT NOT NULL,
    month SMALLINT NOT NULL,
    month_name TEXT NOT NULL,
    day SMALLINT NOT NULL,
    day_of_week SMALLINT NOT NULL,
    is_weekend BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_payment_method (
    payment_method_sk BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_method TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS fact_transactions (
    transaction_sk BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id TEXT NOT NULL UNIQUE,
    customer_sk BIGINT NOT NULL REFERENCES dim_customer(customer_sk),
    account_sk BIGINT NOT NULL REFERENCES dim_account(account_sk),
    merchant_sk BIGINT REFERENCES dim_merchant(merchant_sk),
    branch_sk BIGINT REFERENCES dim_branch(branch_sk),
    date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
    transaction_type TEXT NOT NULL,
    transaction_amount NUMERIC(18, 2) NOT NULL,
    transaction_currency CHAR(3) NOT NULL,
    transaction_status TEXT NOT NULL,
    source_channel TEXT NOT NULL,
    transaction_timestamp TIMESTAMPTZ NOT NULL,
    location TEXT
);
CREATE INDEX IF NOT EXISTS ix_fact_tx_date_channel ON fact_transactions(date_key, source_channel);
CREATE INDEX IF NOT EXISTS ix_fact_tx_customer_date ON fact_transactions(customer_sk, date_key);

CREATE TABLE IF NOT EXISTS fact_payments (
    payment_sk BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_id TEXT NOT NULL UNIQUE,
    transaction_sk BIGINT NOT NULL REFERENCES fact_transactions(transaction_sk),
    payment_method_sk BIGINT NOT NULL REFERENCES dim_payment_method(payment_method_sk),
    date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
    payment_status TEXT NOT NULL,
    payment_reference TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_loans (
    loan_sk BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    loan_id TEXT NOT NULL UNIQUE,
    customer_sk BIGINT NOT NULL REFERENCES dim_customer(customer_sk),
    date_key INTEGER NOT NULL REFERENCES dim_date(date_key),
    loan_type TEXT NOT NULL,
    loan_amount NUMERIC(18, 2) NOT NULL,
    interest_rate NUMERIC(5, 2) NOT NULL,
    loan_status TEXT NOT NULL
);

-- Persistent text staging keeps bulk COPY fast and lets SQL perform the merge.
CREATE TABLE IF NOT EXISTS stg_customer (customer_id TEXT, customer_name TEXT, email TEXT, phone_number TEXT, city TEXT, state TEXT, customer_status TEXT, registration_date TEXT);
CREATE TABLE IF NOT EXISTS stg_branch (branch_id TEXT, branch_name TEXT, branch_city TEXT, branch_state TEXT, branch_code TEXT);
CREATE TABLE IF NOT EXISTS stg_merchant (merchant_id TEXT, merchant_name TEXT, merchant_category TEXT, merchant_location TEXT, merchant_status TEXT);
CREATE TABLE IF NOT EXISTS stg_account (account_id TEXT, customer_id TEXT, account_type TEXT, account_balance TEXT, account_opening_date TEXT, branch_id TEXT, account_status TEXT);
CREATE TABLE IF NOT EXISTS stg_transaction (transaction_id TEXT, customer_id TEXT, account_id TEXT, transaction_type TEXT, transaction_amount TEXT, transaction_currency TEXT, transaction_timestamp TEXT, transaction_status TEXT, source_channel TEXT, merchant_id TEXT, location TEXT, reference_number TEXT, date_key TEXT, branch_id TEXT);
CREATE TABLE IF NOT EXISTS stg_payment (payment_id TEXT, transaction_id TEXT, payment_method TEXT, payment_status TEXT, payment_timestamp TEXT, payment_reference TEXT);
CREATE TABLE IF NOT EXISTS stg_loan (loan_id TEXT, customer_id TEXT, loan_type TEXT, loan_amount TEXT, interest_rate TEXT, loan_start_date TEXT, loan_end_date TEXT, loan_status TEXT);

CREATE OR REPLACE PROCEDURE merge_dim_customer_scd2()
LANGUAGE plpgsql
AS $$
BEGIN
    UPDATE dim_customer AS current_row
       SET valid_to = CURRENT_DATE - 1,
           is_current = FALSE
      FROM stg_customer AS incoming
     WHERE current_row.customer_id = incoming.customer_id
       AND current_row.is_current
       AND current_row.valid_from < CURRENT_DATE
       AND ROW(current_row.customer_name, current_row.email, current_row.phone_number, current_row.city, current_row.state, current_row.customer_status)
           IS DISTINCT FROM ROW(incoming.customer_name, NULLIF(incoming.email, ''), NULLIF(incoming.phone_number, ''), incoming.city, incoming.state, incoming.customer_status);

    -- Date-grain validity coalesces repeated same-day edits into today's row.
    UPDATE dim_customer AS current_row
       SET customer_name = incoming.customer_name,
           email = NULLIF(incoming.email, ''),
           phone_number = NULLIF(incoming.phone_number, ''),
           city = incoming.city,
           state = incoming.state,
           customer_status = incoming.customer_status
      FROM stg_customer AS incoming
     WHERE current_row.customer_id = incoming.customer_id
       AND current_row.is_current
       AND current_row.valid_from >= CURRENT_DATE
       AND ROW(current_row.customer_name, current_row.email, current_row.phone_number, current_row.city, current_row.state, current_row.customer_status)
           IS DISTINCT FROM ROW(incoming.customer_name, NULLIF(incoming.email, ''), NULLIF(incoming.phone_number, ''), incoming.city, incoming.state, incoming.customer_status);

    INSERT INTO dim_customer (customer_id, customer_name, email, phone_number, city, state, customer_status, valid_from, valid_to, is_current)
    SELECT incoming.customer_id, incoming.customer_name, NULLIF(incoming.email, ''), NULLIF(incoming.phone_number, ''),
           incoming.city, incoming.state, incoming.customer_status,
           CASE WHEN EXISTS (SELECT 1 FROM dim_customer old WHERE old.customer_id = incoming.customer_id)
                THEN CURRENT_DATE ELSE COALESCE(NULLIF(incoming.registration_date, '')::DATE, CURRENT_DATE) END,
           DATE '9999-12-31', TRUE
      FROM stg_customer AS incoming
      LEFT JOIN dim_customer AS current_row ON current_row.customer_id = incoming.customer_id AND current_row.is_current
     WHERE current_row.customer_sk IS NULL
        OR ROW(current_row.customer_name, current_row.email, current_row.phone_number, current_row.city, current_row.state, current_row.customer_status)
           IS DISTINCT FROM ROW(incoming.customer_name, NULLIF(incoming.email, ''), NULLIF(incoming.phone_number, ''), incoming.city, incoming.state, incoming.customer_status);
END;
$$;
