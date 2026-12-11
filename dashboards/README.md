# Banking Analytics dashboard

`preview.html` is a generated, self-contained overview from the latest local Gold CSVs. Rebuild it with:

```powershell
python scripts/build_dashboard_preview.py --data-root data
```

For Power BI Desktop, connect to the PostgreSQL warehouse created by `database/warehouse_schema.sql`, import the fact and dimension tables, and create these relationships:

- `fact_transactions[customer_sk]` → `dim_customer[customer_sk]`
- `fact_transactions[account_sk]` → `dim_account[account_sk]`
- `fact_transactions[branch_sk]` → `dim_branch[branch_sk]`
- `fact_transactions[merchant_sk]` → `dim_merchant[merchant_sk]`
- `fact_transactions[date_key]` → `dim_date[date_key]`
- `fact_payments[payment_method_sk]` → `dim_payment_method[payment_method_sk]`
- `fact_payments[date_key]` and `fact_loans[date_key]` → `dim_date[date_key]`
- `fact_payments[transaction_sk]` → `fact_transactions[transaction_sk]`

Import `data/gold/anomaly_flags.csv` as `anomaly_flags`; it is intentionally separate because these rows are review signals, not confirmed fraud. Add the measures in [`measures.dax`](measures.dax).

Suggested report pages: Transaction Overview (volume, value, success/failure, daily/monthly trend, channel); Customer Analytics (active customers, city/state, top transaction value); Payment Analytics (method/status mix); Branch Performance (count/value/success rate); Loan Analytics (amount/status/type); Anomaly Monitoring (count by rule, review queue, timestamps). Use a date slicer from `dim_date` and show `review_status` clearly.

The `.pbix` authoring step requires Power BI Desktop on Windows and a running PostgreSQL warehouse; the repository includes the tested-data HTML preview and the model/measures needed to assemble the report.
