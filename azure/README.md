# Azure extension (opt-in)

The Bicep template creates a low-cost ADLS Gen2 storage account with hierarchical namespace, a private filesystem, and an RBAC-enabled Key Vault. Public blob access and shared-key authentication are disabled. It grants no user access unless `principalObjectId` is supplied. Compute resources such as Databricks and Synapse are intentionally not deployed by default because they can create ongoing costs.

## Deploy the storage foundation

1. Install Azure CLI and sign in: `az login`.
2. Create or select a resource group in a region you can use.
3. Copy `parameters.example.json` to a local file (do not commit it), replace the storage account name with a globally unique lowercase name, and optionally set your signed-in object ID from `az ad signed-in-user show --query id -o tsv`.
4. Deploy:

```powershell
az group create --name rg-banking-data-dev --location centralindia
az deployment group create --resource-group rg-banking-data-dev --template-file azure/main.bicep --parameters @azure/parameters.local.json
```

Assign the least-privilege **Storage Blob Data Contributor** role at the storage account or filesystem scope to the identity that runs uploads. For local development, `DefaultAzureCredential` can use the Azure CLI identity from `az login`; in a hosted environment use managed identity. The uploader never reads or accepts an account key.

Upload a small local dataset:

```powershell
python -m pip install -r requirements-azure.txt
$env:AZURE_STORAGE_ACCOUNT = "yourstorageaccount"
python -m src.azure.upload_lake --data-root data --filesystem banking-lake
```

Stop after uploading or processing. No Databricks cluster or Synapse workspace is created by this template. [ADLS Gen2 requires hierarchical namespace on a StorageV2 account](https://learn.microsoft.com/en-us/azure/storage/blobs/create-data-lake-storage-account).
