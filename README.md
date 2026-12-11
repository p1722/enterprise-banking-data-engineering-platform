# Enterprise Banking Data Engineering Platform

A local-first portfolio project for generating, ingesting, validating, transforming, and analyzing synthetic banking data. It demonstrates a batch data lake workflow and includes optional PostgreSQL, Kafka, Spark, Airflow, and Azure integrations. **Every identity, account, payment, and transaction generated here is synthetic. Never use real customer financial data.**

## What is implemented

The dependency-light local path is runnable without PostgreSQL, Kafka, Spark, Airflow, or Azure:

```text
Synthetic CSV/JSONL → audited Bronze → validated Silver + quarantine → Gold facts and metrics → HTML dashboard
```

The repository also contains optional adapters and deployment assets for REST and PostgreSQL ingestion, Kafka events, Spark/Delta, a PostgreSQL operational schema and star schema, Airflow, Docker Compose, ADLS Gen2/ADF/Synapse, and Power BI model measures. The local Python path and tests are verified. External services and cloud resources require their own dependencies, credentials, and runtime; see the validation notes below before treating those integrations as deployed.

## Architecture concepts

- **Synthetic source generation:** seeded generation creates linked customers, accounts, branches, merchants, transactions, payments, and loans. CSV, JSON Lines, or both are supported. Configurable missing, invalid, and duplicate rates let the quality checks be demonstrated safely.
- **Batch ingestion:** CSV/JSON records are written as JSONL envelopes containing the original record and source metadata. SHA-256 checksums, atomic file replacement, and an append-only audit file make retries idempotent for an entity and source payload.
- **Medallion lake:** Bronze preserves source records; Silver normalizes and validates them; invalid records go to quarantine; Gold contains facts, dimensions, KPI aggregates, and anomaly-review signals. Reconciliation counts are written to a quality report.
- **Warehouse:** PostgreSQL DDL defines operational tables and a star schema. Customer history uses SCD Type 2; branch, merchant, and account dimensions use Type 1 merges. Warehouse facts are upserted by business identifier.
- **Streaming:** Kafka producer/consumer and Spark Structured Streaming examples publish and land transaction events. The Python consumer commits offsets after writing its batch; a crash may replay that batch, so Silver deduplicates transaction IDs. Anomaly rules flag records for review and do not label them confirmed fraud.
- **Orchestration and cloud:** the Airflow DAG sequences generation through warehouse loading. Azure assets are opt-in: Bicep provisions a storage foundation and ADF identity/linked service; upload uses `DefaultAzureCredential`. Databricks and Synapse compute are deliberately not deployed by default to limit cost.

The detailed flow is in [`docs/architecture.md`](docs/architecture.md).

## macOS setup (VS Code terminal)

Install Python 3, Git, VS Code, and Docker Desktop. Open this repository folder in VS Code, start Docker Desktop when you need optional services, then choose **Terminal → New Terminal**. These commands use zsh, the default VS Code terminal on macOS:

```bash
python3 --version
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements-dev.txt
```

Run the local demo and checks:

```bash
python scripts/verify_setup.py
python scripts/run_local_pipeline.py --profile demo
python scripts/check_quality.py
python scripts/build_dashboard_preview.py
python -m pytest
open dashboards/preview.html
```

Expected result: the pipeline prints generated row counts and stage timings, the quality command ends with `Quality gate passed.`, pytest reports passing tests, and the dashboard opens in your default browser. The core demo does not need a `.env` file or Docker. For PostgreSQL, Kafka, Airflow, or Azure settings, copy the safe template and edit `.env` locally:

```bash
cp .env.example .env
```

Git ignores `.env` and generated contents under `data/`; do not force-add either when publishing the repository. For Docker service commands and optional integrations, follow the sections below. PostgreSQL uses port 5432 by default; if that port is already occupied on your Mac, set `POSTGRES_PORT=5433` in `.env` before starting Compose.

## Windows 11 setup (PowerShell)

### Install the local development tools

Install Git, VS Code, and the Python install manager with WinGet, then reopen PowerShell. If WinGet is unavailable, use the official [Git for Windows](https://git-scm.com/install/win), [VS Code](https://code.visualstudio.com/download), and [Python for Windows](https://www.python.org/downloads/windows/) downloads.

```powershell
winget install --id Git.Git --exact --source winget
winget install --id Microsoft.VisualStudioCode --exact --source winget
winget install 9NQ7512CXL7T
py install 3.12
```

Open this folder in VS Code and select **Python: Select Interpreter** from the Command Palette (`Ctrl+Shift+P`), then choose the project `.venv` created below. The VS Code Python and Pylance extensions are recommended.

### Create the project environment

Run from the repository root:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements-dev.txt
Copy-Item .env.example .env
```

The venv keeps package versions separate from other projects. `.env.example` is safe to share; `.env` is ignored by Git. Core local generation and processing use the Python standard library. `requirements-dev.txt` adds pytest and Ruff for project checks.

If PowerShell blocks environment activation, use the interpreter directly without changing the machine-wide execution policy:

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
```

### Run the local end-to-end demonstration

```powershell
python scripts/verify_setup.py
python scripts/run_local_pipeline.py --profile demo
python scripts/check_quality.py
python scripts/build_dashboard_preview.py
python -m pytest
Invoke-Item .\dashboards\preview.html
```

Expected result: the pipeline prints generated row counts, stage timings, and Gold fact counts. The quality command ends with `Quality gate passed.` and pytest reports the passing test count. The dashboard is a self-contained HTML file and opens in your default browser. Generated data stays under ignored `data/`.

To test controlled data-quality issues:

```powershell
python scripts/run_local_pipeline.py --data-root data\quality-demo --transactions 2000 --missing-rate 0.02 --invalid-rate 0.01 --duplicate-rate 0.01
python scripts/check_quality.py --report data\quality-demo\silver\quality_report.json
```

To make a larger synthetic dataset, use `--profile target` (100,000 customers, 200,000 accounts, 50,000 merchants, 1,000,000 transactions, 200 branches, and 50,000 loans). Check free disk space first; transaction data is generated as files and target-sized output can consume substantial disk space. Volumes can be overridden with `--customers`, `--accounts`, `--merchants`, `--transactions`, `--branches`, and `--loans`.

Standalone generation is also available:

```powershell
python -m src.data_generation.generator --profile demo --format both --output data\raw\manual-demo
```

## Optional integrations

Install only the package group for the component you want to explore:

```powershell
python -m pip install -r requirements-warehouse.txt   # PostgreSQL client
python -m pip install -r requirements-streaming.txt   # Kafka Python client
python -m pip install -r requirements-spark.txt       # PySpark + Delta Lake
python -m pip install -r requirements-azure.txt       # Azure identity + ADLS SDK
python -m pip install -r requirements-analytics.txt   # Pandas + NumPy utilities
```

### Docker services

Install Docker Desktop and start it, then set a local password in `.env` (`POSTGRES_PASSWORD=...`). Compose binds service ports to localhost. PostgreSQL uses host port 5432 by default; if another local PostgreSQL already occupies it, set `POSTGRES_PORT=5433` in `.env` (the Compose container still listens internally on 5432). Start PostgreSQL and Kafka:

```powershell
docker compose up -d postgres kafka
docker compose ps
```

The Kafka data volume is initialized with the container's UID 1000 before the broker starts, so the non-root Kafka process can write KRaft metadata without deleting the persistent volume.

Load the local Silver data into PostgreSQL, then load the warehouse facts and dimensions:

```powershell
python -m pip install -r requirements-warehouse.txt
python database/load_source.py --data-root data
python database/load_warehouse.py --data-root data
```

The first script loads the operational schema; the second stages data and merges the star schema. Inspect `database/analytics.sql` for example KPI queries. Stop local services when finished with `docker compose down`; add `-v` only if you want to remove persisted database and Kafka data.

Run Airflow (includes PostgreSQL and Kafka) with:

```powershell
docker compose --profile orchestration up --build -d
docker compose logs airflow
```

Open `http://localhost:8080` and use the credentials printed by the Airflow standalone startup logs. Leave email settings blank to disable failure email. Stop with `docker compose --profile orchestration down`.

The Spark service profile is available with `docker compose --profile spark up -d`. Alternatively, use a local Java 17+ runtime and `requirements-spark.txt`, then run the job in local mode:

```powershell
python -m src.processing.spark_job --data-root data --format delta --master "local[*]"
```

It reads Bronze transactions/reference IDs and writes partitioned Spark Silver/Gold output under `data/silver/spark` and `data/gold/spark`. Verify the selected Spark/Delta compatibility in `requirements-spark.txt` when upgrading either package.

### Kafka producer and consumer

With Kafka running and `requirements-streaming.txt` installed:

```powershell
python scripts/create_kafka_topic.py --topic banking.transactions --partitions 3
python -m src.streaming.producer --topic banking.transactions --limit 100
python -m src.streaming.consumer --topic banking.transactions --max-messages 100
```

For Spark Structured Streaming, the Kafka connector is passed to `spark-submit` with `--packages`. The Compose `spark-stream` service keeps the query running in the background, starts after Kafka and Spark are available, stores the Ivy package cache in writable `/tmp/spark-ivy`, and uses a persistent project checkpoint so it can resume after a restart.

With a local Spark installation:

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0 src/streaming/spark_structured_stream.py --topic banking.transactions --bootstrap-servers 127.0.0.1:9092 --starting-offsets latest --data-root data --checkpoint data/checkpoints/kafka_transactions
```

Start the Docker Compose streaming service and follow its logs:

```bash
docker compose --profile spark up -d spark-stream
docker compose --profile spark logs -f spark-stream
```

Publish events from another terminal with the Python producer; host-side clients use `127.0.0.1:9092` while Compose-internal clients use `kafka:19092`. Stop only the stream with `docker compose --profile spark stop spark-stream`. Checkpoints are kept under ignored `data/checkpoints/` and should be preserved for recovery. Python consumer replay may write duplicate events after a crash; the Silver layer deduplicates transaction IDs.

### Other source adapters

REST ingestion uses a paginated `limit`/`offset` JSON API. A bearer token, if needed, is read from the environment and never written to the audit log:

```powershell
$env:API_BEARER_TOKEN = "your-local-token"
python -m src.ingestion.api_source --url "https://your-api.example/transactions" --entity transactions --token-env API_BEARER_TOKEN
```

PostgreSQL extraction supports a full extract or a watermark column. Configure the connection in `.env`, install `requirements-warehouse.txt`, then run e.g. `python -m src.ingestion.postgres_source --table public.transactions --entity transactions --incremental-column updated_at`. Initial values can be supplied with `--since`; subsequent watermarks are stored under Bronze `_audit/`.

### Azure and Power BI

See [`azure/README.md`](azure/README.md) for the optional ADLS Gen2 Bicep deployment and upload instructions. Azure resources require an Azure subscription, CLI login, and appropriately scoped RBAC. Stop/delete resources after the exercise. ADF pipeline assets and Synapse DDL are starter assets requiring environment-specific names and deployment configuration.

[`dashboards/measures.dax`](dashboards/measures.dax) and [`dashboards/README.md`](dashboards/README.md) document the Power BI model. The repository includes a tested-data HTML preview, not a `.pbix`; assembling a PBIX requires Power BI Desktop on Windows and a running PostgreSQL warehouse.

## Repository map

```text
config/                 Quality and anomaly rules (TOML)
data/                   Ignored local raw, Bronze, Silver, Gold, quarantine outputs
database/               Operational and star-schema DDL, loaders, analytical SQL
src/data_generation/    Seeded synthetic linked datasets
src/ingestion/          File, REST, and PostgreSQL source adapters
src/processing/         Local medallion and optional Spark jobs
src/quality/            Transaction checks and configurable anomaly rules
src/streaming/          Kafka producer/consumer and Spark stream ingestion
src/transformation/     SCD Type 1/2 warehouse merge helpers
src/azure/              Default-credential ADLS uploader
airflow/dags/           Retryable synthetic batch orchestration DAG
azure/                  Bicep, ADF JSON assets, Synapse DDL, setup notes
docker/                 Airflow image; root Compose for local services
dashboards/             DAX measures, Power BI notes, generated HTML preview
tests/                  Unit and end-to-end local pipeline tests
docs/                   Architecture and performance report
scripts/                Run, verify, quality gate, Kafka topic, dashboard tools
```

## Validation and implementation boundaries

Automated checks cover the synthetic generator, quality rules, idempotent file/API ingestion, and the local pipeline including anomaly output. CI runs Ruff and pytest on Python 3.12. Docker services, PostgreSQL SQL execution, Kafka connectivity, Spark/Delta jobs, Azure deployment, and Power BI Desktop need their respective external runtimes and were not run by the local-only validation. No Azure resource is created by the normal local commands.

## Security and cost

- Never commit `.env`, generated data, local Azure parameters, or credentials.
- Use synthetic data only; contact information uses reserved `example.invalid` addresses and dummy phone values.
- The Azure uploader uses `DefaultAzureCredential`; do not add storage keys to source control.
- Anomaly records are review signals, not confirmed fraud conclusions.
- Docker ports bind to `127.0.0.1`. Keep the optional local stack stopped when idle.
- Bicep deploys a storage foundation only. Databricks, Synapse, and other billable compute require a deliberate separate deployment.

## Learning sequence

The complete portfolio path is represented in the code: setup → generation → source schemas → batch/API/DB ingestion → Bronze/Silver/Gold → Spark → warehouse/SCD → Kafka → Airflow → quality/anomaly → Docker/CI → Azure → dashboard and documentation. Start with the core local demo, then enable one optional service group at a time so each new component can be isolated and explained.
