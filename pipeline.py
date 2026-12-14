"""Validate and atomically load a synthetic transaction CSV into SQLite."""
import argparse
import csv
import hashlib
import io
import json
import logging
import re
import sqlite3
from contextlib import closing
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

LOG = logging.getLogger(__name__)
FIELDS = ['transaction_id', 'transaction_date', 'amount', 'currency']
SCHEMA = Path(__file__).resolve().parent / 'sql' / 'schema.sql'


class DataQualityError(ValueError):
    """Input is invalid; correct it before retrying."""


def validate(raw):
    if not raw.strip():
        raise DataQualityError('Empty input file')
    try:
        reader = csv.DictReader(io.StringIO(raw.decode('utf-8-sig'), newline=''), strict=True)
        if reader.fieldnames != FIELDS:
            raise DataQualityError(f'Expected CSV columns: {FIELDS}')
        rows, seen = [], set()
        for line, row in enumerate(reader, 2):
            if None in row or any(row[k] is None for k in FIELDS):
                raise DataQualityError(f'Line {line}: incorrect column count')
            txn, day, amount, currency = (row[k].strip() for k in FIELDS)
            if not txn or txn in seen:
                raise DataQualityError(f'Line {line}: empty or duplicate transaction ID')
            try:
                if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', day):
                    raise ValueError('Date format')
                date.fromisoformat(day)
                if not re.fullmatch(r'\d{1,12}(\.\d{1,2})?', amount):
                    raise ValueError('Amount format')
                value = Decimal(amount)
                if value <= 0 or currency != 'INR':
                    raise ValueError('Amount or currency')
            except (ValueError, InvalidOperation) as exc:
                raise DataQualityError(f'Line {line}: invalid date, amount or currency') from exc
            seen.add(txn)
            rows.append((txn, day, int(value * 100), currency))
    except (UnicodeError, csv.Error) as exc:
        raise DataQualityError('Invalid CSV encoding or syntax') from exc
    if not rows:
        raise DataQualityError('CSV has no data rows')
    return rows


def run_pipeline(source, database):
    source, database = Path(source), Path(database)
    raw = source.read_bytes()
    rows = validate(raw)
    batch_id = hashlib.sha256(raw).hexdigest()
    expected_total = sum(row[2] for row in rows)
    if expected_total > 2**63 - 1:
        raise DataQualityError('Batch total exceeds database integer range')
    database.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(database, timeout=30)) as conn:
        conn.execute('PRAGMA foreign_keys = ON')
        conn.executescript(SCHEMA.read_text())
        try:
            with conn:
                conn.execute('BEGIN IMMEDIATE')
                prior = conn.execute('SELECT row_count, total_minor FROM batches WHERE batch_id=?', (batch_id,)).fetchone()
                if prior is not None:
                    actual = conn.execute('SELECT COUNT(*), COALESCE(SUM(amount_minor), 0) FROM transactions WHERE batch_id=?', (batch_id,)).fetchone()
                    if prior != actual or prior != (len(rows), expected_total):
                        raise RuntimeError('Existing batch failed reconciliation')
                    return {'status': 'already_loaded', 'batch_id': batch_id, 'rows': prior[0], 'total_minor': prior[1]}
                conn.execute('INSERT INTO batches(batch_id, row_count, total_minor) VALUES (?, ?, ?)', (batch_id, len(rows), expected_total))
                conn.executemany('INSERT INTO transactions VALUES (?, ?, ?, ?, ?)', [(*row, batch_id) for row in rows])
                actual = conn.execute('SELECT COUNT(*), COALESCE(SUM(amount_minor), 0) FROM transactions WHERE batch_id=?', (batch_id,)).fetchone()
                if actual != (len(rows), expected_total):
                    raise RuntimeError('Reconciliation failed; batch rolled back')
        except sqlite3.IntegrityError as exc:
            raise DataQualityError('Database constraint failed; possible transaction ID already loaded in another batch') from exc
    return {'status': 'loaded', 'batch_id': batch_id, 'rows': len(rows), 'total_minor': expected_total}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', default='data/transactions.csv')
    parser.add_argument('--db', default='output/warehouse.db')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s')
    try:
        result = run_pipeline(args.input, args.db)
        LOG.info('%s', json.dumps(result))
    except (OSError, DataQualityError, sqlite3.Error, RuntimeError) as exc:
        LOG.error('%s', json.dumps({'status': 'failed', 'error_type': type(exc).__name__, 'message': str(exc)}))
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
