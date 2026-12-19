-- The statements whose paths are pinned (P1, `src/chosen.rs`), and the lake they run over. Each line is one statement,
-- run as the HTTP door runs it (`statement::run`, its answer in JSON); `tier` tiers every table. The lines after
-- `-- pinned` have their choices written in choices.txt beside this file: `node::tests::every_statement_takes_its_pinned_path`
-- fails on a statement whose choices changed, showing them, and `PONDRA_BLESS=1` writes them again. Each table's
-- columns start with its own letter, so a scan's columns say which table it reads.
CREATE TABLE orders (o_id BIGINT, o_customer BIGINT, o_total DOUBLE, o_day BIGINT)
CREATE TABLE customers (c_id BIGINT PRIMARY KEY, c_name VARCHAR, c_region VARCHAR)
CREATE TABLE notes (n_id BIGINT, n_text VARCHAR)
INSERT INTO customers SELECT value, 'c' || CAST(value AS VARCHAR), CASE WHEN value % 3 = 0 THEN 'us' ELSE 'eu' END FROM range(0, 100)
INSERT INTO orders SELECT value, value % 100, value * 1.5, value % 30 FROM range(0, 5000)
tier
INSERT INTO orders VALUES (5000, 1, 10.0, 31)
INSERT INTO notes VALUES (1, 'first')
CREATE VIEW big_orders AS SELECT o_id, o_total FROM orders WHERE o_total > 100
CREATE MATERIALIZED VIEW per_region AS SELECT c_region, count(*) AS n, sum(o_total) AS total FROM orders JOIN customers ON o_customer = c_id GROUP BY c_region
-- pinned
SELECT c_name FROM customers WHERE c_id = 7
SELECT count(*) FROM orders
SELECT count(*) FROM orders
SELECT * FROM notes
SELECT o_id, o_total FROM orders WHERE o_total > 7000 ORDER BY o_total DESC LIMIT 5
SELECT o_customer, sum(o_total) AS s FROM orders GROUP BY o_customer ORDER BY s DESC LIMIT 3
SELECT o_day, count(*) FROM orders WHERE o_day < 3 GROUP BY o_day ORDER BY o_day
SELECT c_region, count(*) FROM orders JOIN customers ON o_customer = c_id GROUP BY c_region ORDER BY c_region
SELECT c_name, count(*) FROM orders JOIN customers ON o_customer = c_id GROUP BY c_name ORDER BY c_name
SELECT count(*) FROM orders LEFT JOIN customers ON o_customer = c_id WHERE c_name IS NULL
SELECT c_name FROM customers WHERE c_id IN (SELECT o_customer FROM orders WHERE o_total > 7450) ORDER BY c_name
SELECT c_name, (SELECT count(*) FROM orders WHERE o_customer = c_id) AS n FROM customers WHERE c_id < 3 ORDER BY c_name
SELECT o_id, sum(o_total) OVER (PARTITION BY o_customer ORDER BY o_id) AS running FROM orders WHERE o_customer = 3 ORDER BY o_id LIMIT 3
SELECT * FROM big_orders ORDER BY o_id LIMIT 2
SELECT * FROM per_region ORDER BY c_region
SELECT DISTINCT c_region FROM customers ORDER BY c_region
SELECT o_id FROM orders ORDER BY o_id DESC LIMIT 1
