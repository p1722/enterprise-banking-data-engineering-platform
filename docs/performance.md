# Local demonstration measurement

Measured on 2026-12-11 with `scripts/run_local_pipeline.py --profile demo` using a temporary ignored data directory.

| Stage | Elapsed |
| --- | ---: |
| Synthetic generation | 0.0231 s |
| Batch ingestion | 0.1334 s |
| Silver and Gold transforms | 0.0587 s |
| Total | 0.2152 s |

The run used Python 3.11.8 on macOS 15.8.3 arm64 and generated 100 customers, 200 accounts, 50 merchants, 20 branches, 1,000 transactions, 1,000 payments, and 50 loans. Gold contained 1,000 transaction facts, 1,000 payment facts, and 50 loan facts. The quality gate passed with reconciled row counts and no rejected rows.

This is one small local demonstration run, not a throughput benchmark or production SLA. The measured host is not the target Windows 11 environment, and no PostgreSQL, Kafka, Spark, Docker, or Azure service was included. For repeatable comparisons, run the same seed and dataset several times, record hardware and warm/cold state, then test larger `--transactions` values. The generator streams output files; the local Silver/Gold job keeps reference-key sets and small aggregates in memory, so a target-sized benchmark should measure memory and available disk as well as elapsed time.
