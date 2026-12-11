-- Synthetic operational source schema. Never load real customer finance data here.
CREATE TABLE IF NOT EXISTS branches (
    branch_id TEXT PRIMARY KEY,
    branch_name TEXT NOT NULL,
    branch_city TEXT NOT NULL,
    branch_state TEXT NOT NULL,
    branch_code TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS customers (
    customer_id TEXT PRIMARY KEY,
    customer_name TEXT NOT NULL,
    date_of_birth DATE NOT NULL,
    gender TEXT,
    email TEXT,
    phone_number TEXT,
    city TEXT,
    state TEXT,
    country TEXT NOT NULL,
    registration_date DATE NOT NULL,
    customer_status TEXT NOT NULL CHECK (customer_status IN ('ACTIVE', 'INACTIVE', 'CLOSED'))
);

CREATE TABLE IF NOT EXISTS accounts (
    account_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES customers(customer_id),
    account_type TEXT NOT NULL,
    account_balance NUMERIC(18, 2) NOT NULL CHECK (account_balance >= 0),
    account_opening_date DATE NOT NULL,
    branch_id TEXT NOT NULL REFERENCES branches(branch_id),
    account_status TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS merchants (
    merchant_id TEXT PRIMARY KEY,
    merchant_name TEXT NOT NULL,
    merchant_category TEXT NOT NULL,
    merchant_location TEXT NOT NULL,
    merchant_status TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS transactions (
    transaction_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES customers(customer_id),
    account_id TEXT NOT NULL REFERENCES accounts(account_id),
    transaction_type TEXT NOT NULL,
    transaction_amount NUMERIC(18, 2) NOT NULL CHECK (transaction_amount > 0),
    transaction_currency CHAR(3) NOT NULL,
    transaction_timestamp TIMESTAMPTZ NOT NULL,
    transaction_status TEXT NOT NULL CHECK (transaction_status IN ('SUCCESS', 'FAILED', 'PENDING')),
    source_channel TEXT NOT NULL,
    merchant_id TEXT REFERENCES merchants(merchant_id),
    location TEXT,
    reference_number TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS payments (
    payment_id TEXT PRIMARY KEY,
    transaction_id TEXT NOT NULL REFERENCES transactions(transaction_id),
    payment_method TEXT NOT NULL,
    payment_status TEXT NOT NULL CHECK (payment_status IN ('SUCCESS', 'FAILED', 'PENDING')),
    payment_timestamp TIMESTAMPTZ NOT NULL,
    payment_reference TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS loans (
    loan_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES customers(customer_id),
    loan_type TEXT NOT NULL,
    loan_amount NUMERIC(18, 2) NOT NULL CHECK (loan_amount > 0),
    interest_rate NUMERIC(5, 2) NOT NULL,
    loan_start_date DATE NOT NULL,
    loan_end_date DATE NOT NULL,
    loan_status TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_transactions_timestamp ON transactions(transaction_timestamp);
CREATE INDEX IF NOT EXISTS ix_transactions_customer_time ON transactions(customer_id, transaction_timestamp);
CREATE INDEX IF NOT EXISTS ix_transactions_channel_status ON transactions(source_channel, transaction_status);
