# Platform architecture

```mermaid
flowchart LR
  subgraph Sources[Sources]
    Gen[Synthetic generator\nCSV / JSONL]
    REST[Paginated REST JSON]
    PG[(PostgreSQL source tables)]
    Events[Transaction events]
  end

  subgraph Intake[Ingestion adapters]
    Batch[File batch loader\nchecksum + audit]
    API[REST adapter\nretry + token redaction]
    PGExtract[Postgres cursor extract\noptional watermark]
    Producer[Kafka producer]
    Consumer[Kafka consumer\noffset after flush]
    SS[Spark Structured Streaming\ncheckpoint + batch paths]
  end

  subgraph Lake[Local data lake]
    Bronze[(Bronze\nsource record + metadata)]
    Silver[(Silver\nvalidated + deduped CSV)]
    Quarantine[(Quarantine\nrejected records)]
    Gold[(Gold\nfacts + dimensions + KPIs)]
  end

  subgraph Serving[Serving and analysis]
    PGSource[(PostgreSQL operational schema)]
    DWH[(PostgreSQL star schema\nSCD 1 / SCD 2)]
    SQL[Analytical SQL]
    BI[HTML preview / Power BI model]
  end

  Airflow[Airflow daily DAG]
  Spark[PySpark batch job\nParquet / Delta]
  Azure[Optional Azure\nADLS / ADF / Synapse assets]

  Gen --> Batch
  REST --> API
  PG --> PGExtract
  Events --> Producer --> Consumer --> Bronze
  Events --> Producer --> SS --> Bronze
  Batch --> Bronze
  API --> Bronze
  PGExtract --> Bronze
  Bronze --> Silver
  Silver -->|invalid| Quarantine
  Silver --> Gold
  Silver --> PGSource
  Gold --> DWH --> SQL --> BI
  Bronze -. optional distributed processing .-> Spark
  Airflow -. coordinates .-> Gen
  Airflow -. coordinates .-> Batch
  Airflow -. coordinates .-> Silver
  Airflow -. coordinates .-> DWH
  Gold -. explicit upload / cloud assets .-> Azure
```

The local Python flow runs without external services. PostgreSQL, Kafka, Spark, and Airflow are opt-in local services. Azure resources are separately provisioned and do not start with Docker Compose.

## Layer responsibilities

| Layer | Data | Key behavior |
| --- | --- | --- |
| Raw | Generated CSV or JSONL source snapshots | Seeded and linked synthetic records; optional controlled defects |
| Bronze | JSONL envelopes by entity and ingestion date | Original fields plus source path, checksum, timestamp, and entity metadata; append-only audit |
| Silver | Canonical entity CSVs | Required-field and domain checks, referential checks, duplicate handling, row-level quarantine |
| Gold | Facts, dimensions, dates, metrics, anomaly flags | Transaction/payment/loan facts, descriptive dimensions, daily/monthly/channel/branch/loan summaries |
| Warehouse | PostgreSQL operational schema and star schema | Bulk staging and upserts; customer Type 2 history; branch/merchant/account Type 1 merges |

## Reliability decisions

- File and REST loaders identify identical payloads by a content checksum and write output to a temporary file before publishing it. Audit entries record both written and skipped loads.
- API credentials are environment-supplied; query parameters are removed from logged source URLs.
- The Kafka Python consumer flushes and syncs files before committing offsets. A process crash between writing and committing can replay a poll; business transaction IDs are deduplicated in Silver.
- Spark Structured Streaming uses a checkpoint directory and deterministic `foreachBatch` output folders. Preserve the checkpoint across restarts. Spark and Delta version ranges are pinned together in `requirements-spark.txt`.
- Quality gates check reject percentages, count reconciliation, and freshness. Anomaly rules are configurable in `config/anomaly_rules.toml`; alerts carry a `REVIEW_REQUIRED` status.

## Schema and history

`database/source_schema.sql` defines the synthetic operational tables. `database/warehouse_schema.sql` defines transaction, payment, and loan facts, dimensions, staging tables, and the customer Type 2 merge procedure. Customer changes append versions; descriptive corrections to branch, merchant, and account data overwrite their current dimension row (Type 1). The date-based Type 2 columns use day-level effective dates, so multiple same-day edits are coalesced into that day's current version.

## Cloud extension

`azure/main.bicep` creates an ADLS Gen2 account and filesystem plus an RBAC-based Key Vault and Data Factory identity/linked-service foundation. `azure/adf/` contains importable starter assets; `azure/synapse/warehouse.sql` is a warehouse DDL starting point. The template does not create Databricks or Synapse compute by default. Uploads use Azure Identity credentials rather than account keys.

## Boundaries

The stdlib local pipeline is the self-contained demonstration. Optional external integrations require Docker Desktop, a PostgreSQL/Kafka/Spark/Airflow runtime, or an Azure subscription and permissions. Power BI Desktop authoring is a Windows GUI step; the repository contains the DAX/model guidance and a generated HTML dashboard preview. See the README for tested commands and the current local performance measurement.
