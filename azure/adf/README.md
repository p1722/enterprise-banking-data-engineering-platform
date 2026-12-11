# Azure Data Factory assets

The Bicep template creates a system-assigned identity and the ADLS linked service. In Data Factory Studio, import or recreate the following assets (change linked-service URL to the Bicep output if using a separate factory):

1. `ds_transactions_csv.json`
2. `ds_transactions_parquet.json`
3. `pl_transactions_to_parquet.json`

The pipeline copies the generated transaction CSV from a parameterized raw folder into Parquet under `silver/transactions`. Set `sourceFolder` to the folder containing `transactions.csv`. The factory identity receives Storage Blob Data Contributor from Bicep. This sample Copy Activity performs format conversion; use the Spark/Databricks jobs for validation, deduplication, and business rules.

ADF linked service uses its system-assigned managed identity rather than a storage key. [Microsoft's ADLS Gen2 connector documents this authentication method and the required data access role](https://learn.microsoft.com/en-us/azure/data-factory/connector-azure-data-lake-storage).
