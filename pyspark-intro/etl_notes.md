# Spark Pipeline Architecture Notes

## The Mental Model

A data pipeline is: **get data → clean/transform it → deliver it somewhere**.
Every tool and term maps to one of those three phases.

```
[Source] → [Ingestion] → [Transformation] → [Sink]
              raw              processed        output
```

---

## The Layers

### 1. Orchestrator
Schedules and sequences jobs. Does not touch data — decides *when* to run what,
in what order, and handles failures/retries.

Common tools: Airflow, Prefect, Dagster, AWS Step Functions

> Think of it as the foreman on a construction site — it doesn't lay bricks,
> it coordinates who does what and when.

### 2. Spark (the compute engine)
The thing that actually moves and processes data. Within a Spark job:

**Transformations** — describe *what* to do (lazy, nothing runs yet)
- Examples: `filter()`, `select()`, `withColumn()`, `groupBy()`, `join()`
- Spark builds a query plan from these

**Actions** — trigger execution and return a result
- Examples: `show()`, `count()`, `write()`, `collect()`
- This is when Spark actually runs the plan

### 3. Source & Sink
- **Source:** Where data comes from — S3, a database, Kafka, raw files
- **Sink:** Where results go — a data warehouse (Snowflake, BigQuery), another S3 path, a database

---

## How a Real Pipeline Looks

```
Airflow (orchestrator)
  └── triggers every night at 2am:
        │
        ├── Job 1: Ingest raw logs from S3
        │     Spark reads JSON → writes Parquet (raw layer)
        │
        ├── Job 2: Clean & transform
        │     Spark reads Parquet → filters, joins, derives columns
        │     → writes to cleaned layer
        │
        └── Job 3: Aggregate for reporting
              Spark reads cleaned layer → groupBy, agg
              → writes to BigQuery for dashboards
```

---

## The Prevailing Paradigm: Medallion Architecture

Most modern pipelines organize data into layers (Bronze → Silver → Gold):

| Layer  | Also called         | What it contains                              |
|--------|---------------------|-----------------------------------------------|
| Bronze | Raw / Landing       | Exact copy of source data, unmodified         |
| Silver | Cleaned / Processed | Deduplicated, typed, filtered                 |
| Gold   | Aggregated / Serving| Business-level aggregates, ready for dashboards/ML |

Each Spark job reads from one layer and writes to the next. This keeps raw data
intact (you can always reprocess) and gives each consumer the right level of refinement.

---

## Where "Processors" Fit

"Processor" is not a Spark-specific term — it usually means a Spark job (or a class
wrapping one) responsible for one layer's transformation. Some teams literally call
their classes `RawProcessor`, `CleanProcessor`, etc.

---

## Summary

| Term            | Role                                                        |
|-----------------|-------------------------------------------------------------|
| Orchestrator    | Scheduler/coordinator (Airflow, Prefect)                    |
| Spark           | Compute engine that runs inside each scheduled job          |
| Transformations | Lazy descriptions of what to do (`filter`, `join`, etc.)   |
| Actions         | What actually triggers Spark to run (`write`, `count`, etc.)|
| Medallion layers| Bronze/Silver/Gold — dominant way to organize pipeline stages|
