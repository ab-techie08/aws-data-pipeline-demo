# AWS Data Pipeline Demo — Bronze → Silver → Gold

An end-to-end AWS data engineering demo built around the skills in the
**AWS Certified Data Engineer – Associate (DEA-C01)** exam: ingestion and
transformation, data store management, operations, and security/governance.
It mirrors how I design enterprise ETL (18+ years, Ab Initio/Informatica),
translated to AWS-native services.

> Status: exam attempted December 2026, result pending — this project
> demonstrates the certification skill set hands-on.

## Architecture

```mermaid
flowchart LR
    A[Source files] --> B[S3 Bronze<br/>raw CSV]
    B --> C[AWS Glue ETL<br/>clean, dedupe, validate]
    C --> D[S3 Silver<br/>Parquet, partitioned by date]
    C --> Q[S3 Quarantine<br/>bad rows + reasons]
    D --> E[Athena / Redshift<br/>Gold analytics]
    F[Step Functions<br/>orchestration + retries] --> C
    F --> E
    F --> G[SNS alert on failure]
```

## What it demonstrates (DEA-C01 domains)

| Domain | In this project |
|---|---|
| Data ingestion & transformation | Glue PySpark job (`aws/glue_etl_job.py`), schema handling, de-duplication, quarantine pattern |
| Data store management | S3 medallion layout (bronze/silver/gold), Parquet, date partitioning for Athena partition pruning |
| Data operations & support | Step Functions orchestration with retries + SNS failure alerts (`aws/step_functions.json`), data-quality checks with reasons |
| Security & governance | Least-privilege IAM per stage, Lake Formation / S3 bucket policies per layer (design notes below) |

## Run it locally (no AWS account needed)

The same logic runs locally with the Python standard library:

```bash
python3 src/pipeline.py          # bronze -> silver -> gold, prints gold summary
python3 -m unittest discover tests -v
```

Sample data (`data/sample_orders.csv`) deliberately contains a duplicate,
a missing customer, a negative quantity and a bad date — all four land in
quarantine with reasons, and gold revenue only counts valid completed orders.

## Deploying on AWS

1. Create S3 prefixes `bronze/`, `silver/`, `quarantine/` (separate bucket
   policies; silver/gold readable only by the analytics role).
2. Upload `data/sample_orders.csv` to `bronze/orders/`.
3. Create the Glue job from `aws/glue_etl_job.py` with the three path parameters.
4. Register the silver table and run the gold query in `aws/athena_queries.sql`.
5. Orchestrate with the Step Functions definition in `aws/step_functions.json`.

## Design notes

- **Idempotency:** de-dupe on `order_id`; re-running a partition overwrites it.
- **Data quality as a gate:** invalid rows are quarantined with reasons, never
  silently dropped — the same pattern I use with Ab Initio DQE in enterprise ETL.
- **Cost:** Parquet + date partitioning keeps Athena scans (and cost) small.
- **Governance:** one IAM role per stage; bronze is write-only for ingestion,
  gold is read-only for analysts.
