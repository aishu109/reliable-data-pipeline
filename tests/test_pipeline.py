import sqlite3
import tempfile
import unittest
from pathlib import Path
from pipeline import DataQualityError, run_pipeline

HEADER = 'transaction_id,transaction_date,amount,currency\n'
ROOT = Path(__file__).resolve().parents[1]


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.db = self.root / 'warehouse.db'

    def file(self, content):
        source = self.root / 'batch.csv'
        source.write_text(content)
        return source

    def count(self, table):
        with sqlite3.connect(self.db) as conn:
            return conn.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0]

    def test_valid_batch(self):
        result = run_pipeline(ROOT / 'data/transactions.csv', self.db)
        self.assertEqual((result['status'], result['rows'], result['total_minor']), ('loaded', 3, 225000))
        self.assertEqual(self.count('transactions'), 3)

    def test_identical_rerun(self):
        source = ROOT / 'data/transactions.csv'
        run_pipeline(source, self.db)
        self.assertEqual(run_pipeline(source, self.db)['status'], 'already_loaded')
        self.assertEqual(self.count('transactions'), 3)
        self.assertEqual(self.count('batches'), 1)

    def test_missing_file(self):
        with self.assertRaises(FileNotFoundError):
            run_pipeline(self.root / 'missing.csv', self.db)

    def test_empty_file(self):
        with self.assertRaises(DataQualityError):
            run_pipeline(self.file(''), self.db)

    def test_header_only(self):
        with self.assertRaises(DataQualityError):
            run_pipeline(self.file(HEADER), self.db)

    def test_duplicate_within_file(self):
        with self.assertRaises(DataQualityError):
            run_pipeline(ROOT / 'data/invalid_duplicate.csv', self.db)

    def test_invalid_schema(self):
        with self.assertRaises(DataQualityError):
            run_pipeline(self.file('id,amount\n1,20\n'), self.db)

    def test_invalid_amount_date_currency(self):
        for row in ['A,2026-01-01,-2,INR', 'A,2026-02-30,2,INR', 'A,2026-01-01,1.001,INR', 'A,2026-01-01,2,USD']:
            with self.subTest(row=row), self.assertRaises(DataQualityError):
                run_pipeline(self.file(HEADER + row + '\n'), self.db)

    def test_cross_batch_duplicate_rolls_back_entire_batch(self):
        run_pipeline(ROOT / 'data/transactions.csv', self.db)
        source = self.file(HEADER + 'NEW,2026-01-02,10,INR\nTX001,2026-01-02,20,INR\n')
        with self.assertRaises(DataQualityError):
            run_pipeline(source, self.db)
        self.assertEqual(self.count('transactions'), 3)
        self.assertEqual(self.count('batches'), 1)

    def test_reconciliation_detects_modified_batch(self):
        source = ROOT / 'data/transactions.csv'
        run_pipeline(source, self.db)
        with sqlite3.connect(self.db) as conn:
            conn.execute("UPDATE transactions SET amount_minor=1 WHERE transaction_id='TX001'")
        with self.assertRaises(RuntimeError):
            run_pipeline(source, self.db)


if __name__ == '__main__':
    unittest.main()
