-- Example banking KPI queries for PostgreSQL / Power BI.
SELECT d.full_date,
       COUNT(*) AS transaction_count,
       SUM(f.transaction_amount) AS total_transaction_value,
       AVG(f.transaction_amount) AS average_transaction_amount,
       100.0 * COUNT(*) FILTER (WHERE f.transaction_status = 'SUCCESS') / NULLIF(COUNT(*), 0) AS successful_pct
FROM fact_transactions AS f
JOIN dim_date AS d USING (date_key)
GROUP BY d.full_date
ORDER BY d.full_date;

SELECT b.branch_name,
       COUNT(*) AS transaction_count,
       SUM(f.transaction_amount) AS transaction_value
FROM fact_transactions AS f
JOIN dim_branch AS b USING (branch_sk)
GROUP BY b.branch_name
ORDER BY transaction_value DESC
LIMIT 10;

SELECT source_channel,
       COUNT(*) AS transaction_count,
       SUM(transaction_amount) AS transaction_value,
       COUNT(*) FILTER (WHERE transaction_status = 'FAILED') AS failed_count
FROM fact_transactions
GROUP BY source_channel
ORDER BY transaction_count DESC;

SELECT loan_status, COUNT(*) AS loan_count, SUM(loan_amount) AS loan_amount
FROM fact_loans
GROUP BY loan_status
ORDER BY loan_amount DESC;
