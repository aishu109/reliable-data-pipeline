# Reliable Data Pipeline

A production-inspired, local transaction ingestion pipeline focused on data quality, operational reliability and safe reruns. Uses synthetic INR transaction data; no company code or customer information.

## Architecture

```mermaid
flowchart TD
    A[Synthetic CSV] --> B[Read and validate]
    B -->|Valid| C[SQLite transaction]
    B -->|Invalid| E[Reject and log]
    C --> D[Count and amount reconciliation]
    D -->|Match| F[Commit batch]
    D -->|Mismatch| E
    C -->|Duplicate ID| E
```

## Features

- Missing, empty and header-only file detection; strict CSV schema and data validation.
- Duplicate transaction ID detection within and across batches.
- Integer paise for exact currency arithmetic.
- Atomic transaction loading and rollback on constraint or reconciliation failure.
- SHA-256 batch fingerprint for byte-identical reruns.
- SQL reconciliation and successful-batch audit records.
- Structured CLI logs and nonzero exit status on failure.
- Unit and integration tests, GitHub Actions workflow and optional Airflow 3.x wrapper.

## Quick start (Python 3.10+)

No third-party packages are required for the core pipeline. From the repository root:

```bash
python3 pipeline.py
python3 pipeline.py
python3 -m unittest discover -s tests -v
```

The first run loads 3 transactions totalling 225000 paise (INR 2250.00); the second reports `already_loaded`.

Try a deliberately invalid batch (expected exit code 1):

```bash
python3 pipeline.py --input data/invalid_duplicate.csv
```

Run SQL reconciliation with the SQLite CLI, if installed:

```bash
sqlite3 -header -column output/warehouse.db < sql/reconciliation.sql
```

Or use Python's built-in SQLite module:

```bash
python3 -c "import sqlite3; c=sqlite3.connect('output/warehouse.db'); print(c.execute('SELECT row_count,total_minor FROM batches').fetchall())"
```

## Repository structure

```text
pipeline.py                 Core ingestion and quality logic
 data/                      Synthetic valid and invalid samples
 sql/                       Schema and reconciliation queries
 tests/                     Automated success and failure scenarios
 dags/                      Optional Airflow 3.x integration
 docs/incident-runbook.md   Failure investigation and rerun guidance
 .github/workflows/         CI on pushes and pull requests
```

## Optional Airflow integration

The DAG uses the Airflow 3.x public Task SDK. In an existing Airflow 3.x environment, place `dags/reliable_ingestion.py` in the configured DAG directory, and make the repository root available on each executing worker's Python path (including the `sql` directory alongside `pipeline.py`). Set `PIPELINE_INPUT` to the absolute CSV path and `PIPELINE_DB` to an absolute path on a persistent local volume. Use a single local worker/shared local filesystem for this SQLite demo. Trigger `reliable_ingestion` manually. Invalid data fails without automatic retries; other task failures can retry twice. The core pipeline is independently testable; a live Airflow installation is not included or required.

## Operational design choices

Read the [incident runbook](docs/incident-runbook.md) for investigation and recovery. Byte-identical input is safe to rerun; overlapping IDs in changed batches are rejected, not overwritten. SQLite is a local demonstration backend rather than a distributed warehouse. Future improvements: S3-compatible landing zone, PostgreSQL, file-arrival sensor, separated orchestration tasks, freshness checks, metrics and durable failure auditing.

## References

- [Apache Airflow TaskFlow](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/taskflow.html)
- [SQLite transactions](https://www.sqlite.org/lang_transaction.html)

## Scope

An independently built learning/portfolio project. It is not an employer's production system and does not imply a contribution to Apache Airflow or another third-party repository.
