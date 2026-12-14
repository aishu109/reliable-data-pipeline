-- Every row should show MATCH.
SELECT b.batch_id, b.row_count AS expected_rows,
       COUNT(t.transaction_id) AS actual_rows,
       b.total_minor AS expected_total_minor,
       COALESCE(SUM(t.amount_minor), 0) AS actual_total_minor,
       CASE WHEN b.row_count = COUNT(t.transaction_id)
             AND b.total_minor = COALESCE(SUM(t.amount_minor), 0)
            THEN 'MATCH' ELSE 'MISMATCH' END AS status
FROM batches b LEFT JOIN transactions t ON b.batch_id = t.batch_id
GROUP BY b.batch_id, b.row_count, b.total_minor;

-- Daily transaction volumes and totals (integer paise).
SELECT transaction_date, COUNT(*) AS transactions, SUM(amount_minor) AS total_minor
FROM transactions GROUP BY transaction_date ORDER BY transaction_date;
