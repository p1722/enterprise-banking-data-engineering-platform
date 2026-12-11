-- Azure Synapse dedicated SQL pool variant. Dimensions replicate for small
-- dimension sizes; high-volume facts hash-distribute for join locality.
CREATE TABLE dbo.dim_customer
(
    customer_sk BIGINT NOT NULL,
    customer_id VARCHAR(40) NOT NULL,
    customer_name VARCHAR(200) NOT NULL,
    city VARCHAR(100),
    state VARCHAR(100),
    customer_status VARCHAR(20),
    valid_from DATE NOT NULL,
    valid_to DATE NOT NULL,
    is_current BIT NOT NULL
)
WITH (DISTRIBUTION = REPLICATE, HEAP);

CREATE TABLE dbo.dim_branch
(
    branch_sk BIGINT NOT NULL,
    branch_id VARCHAR(40) NOT NULL,
    branch_name VARCHAR(150) NOT NULL,
    branch_city VARCHAR(100),
    branch_state VARCHAR(100)
)
WITH (DISTRIBUTION = REPLICATE, HEAP);

CREATE TABLE dbo.dim_merchant
(
    merchant_sk BIGINT NOT NULL,
    merchant_id VARCHAR(40) NOT NULL,
    merchant_name VARCHAR(200),
    merchant_category VARCHAR(80),
    merchant_status VARCHAR(20)
)
WITH (DISTRIBUTION = REPLICATE, HEAP);

CREATE TABLE dbo.dim_date
(
    date_key INT NOT NULL,
    full_date DATE NOT NULL,
    calendar_year SMALLINT NOT NULL,
    calendar_quarter TINYINT NOT NULL,
    calendar_month TINYINT NOT NULL,
    day_of_month TINYINT NOT NULL,
    is_weekend BIT NOT NULL
)
WITH (DISTRIBUTION = REPLICATE, HEAP);

CREATE TABLE dbo.fact_transactions
(
    transaction_id VARCHAR(60) NOT NULL,
    customer_sk BIGINT NOT NULL,
    branch_sk BIGINT,
    merchant_sk BIGINT,
    date_key INT NOT NULL,
    transaction_type VARCHAR(32) NOT NULL,
    transaction_amount DECIMAL(18,2) NOT NULL,
    transaction_currency CHAR(3) NOT NULL,
    transaction_status VARCHAR(16) NOT NULL,
    source_channel VARCHAR(32) NOT NULL,
    transaction_timestamp DATETIME2 NOT NULL
)
WITH (DISTRIBUTION = HASH(customer_sk), CLUSTERED COLUMNSTORE INDEX);

CREATE TABLE dbo.fact_loans
(
    loan_id VARCHAR(60) NOT NULL,
    customer_sk BIGINT NOT NULL,
    date_key INT NOT NULL,
    loan_type VARCHAR(32) NOT NULL,
    loan_amount DECIMAL(18,2) NOT NULL,
    interest_rate DECIMAL(5,2) NOT NULL,
    loan_status VARCHAR(16) NOT NULL
)
WITH (DISTRIBUTION = HASH(customer_sk), CLUSTERED COLUMNSTORE INDEX);
