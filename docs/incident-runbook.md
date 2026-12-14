# Incident runbook (simulated)

## Duplicate transaction ID

1. Check the failed batch's structured CLI log and exit status.
2. Confirm whether the duplicate is within the incoming CSV or already present in the warehouse.
3. Compare the input against the source of record; do not delete or silently overwrite warehouse rows.
4. Ask the simulated upstream owner to send corrected data.
5. Run the pipeline against the corrected input. A successful batch is committed atomically.
6. Run `sql/reconciliation.sql` and confirm `MATCH` for each batch.

## Missing or empty file

Check delivery location, filename, size and source availability. Wait for a valid upstream file before rerunning. A missing file raises an OS error; an empty or header-only CSV is a data-quality rejection. No transaction data is committed.

## Identical rerun

An identical file is identified by SHA-256 of its bytes. A rerun verifies stored row counts and amounts and returns `already_loaded`. Files with changed bytes are new batches; overlapping transaction IDs reject the entire batch.

## Limitations

This is a single-machine demonstration. It has no live bank connectivity, object storage, persistent failure table, distributed execution or incident alert integration. CLI/Airflow logs record failures; the database audit table records successful batches only. Count and total checks are not a complete row-level integrity proof.
