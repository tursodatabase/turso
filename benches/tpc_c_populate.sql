-- One TPC-C warehouse at a tenth of the size that the specification asks for: 10,000
-- items, and 300 customers and 300 orders in each of the 10 districts. The text columns
-- are as long as the specification asks for.
--
-- The specification asks for random values. This file calculates them from the row number
-- instead, for example `value * 7919 % 10000`, so that the database is the same each time.

INSERT INTO warehouse
VALUES (1, 'CENTRAL', '1 First Street', 'Suite 1000', 'Springfield', 'CA', '123411111', 0.1, 30000.0);

INSERT INTO district
SELECT
  value, 1, format('DIST-%02d', value), '1 First Street', 'Suite 1000', 'Springfield', 'CA',
  '123411111', value / 100.0, 3000.0, 301
FROM generate_series(1, 10);

INSERT INTO item
SELECT
  value, value * 7919 % 10000 + 1, format('ITEM-%015d', value),
  (value * 7919 % 9901 + 100) / 100.0, format('%038d', value)
FROM generate_series(1, 10000);

INSERT INTO stock
SELECT
  value, 1, value * 7919 % 91 + 10,
  format('%024d', value), format('%024d', value), format('%024d', value),
  format('%024d', value), format('%024d', value), format('%024d', value),
  format('%024d', value), format('%024d', value), format('%024d', value),
  format('%024d', value), 0.0, 0, 0, format('%038d', value)
FROM generate_series(1, 10000);

-- Three customers of a district have the same last name. One customer in ten has bad
-- credit.
INSERT INTO customer
SELECT
  c.value, d.value, 1, format('FIRST-%06d', c.value * 7919 % 300), 'OE',
  format('LAST-%06d', c.value % 100), '1 First Street', 'Suite 1000', 'Springfield', 'CA',
  '123411111', format('%016d', c.value), '2026-01-01 00:00:00',
  iif(c.value % 10 = 0, 'BC', 'GC'), 50000, c.value % 51 / 100.0, -10.0, 10.0, 1, 0,
  format('%0400d', c.value)
FROM generate_series(1, 10) AS d, generate_series(1, 300) AS c;

INSERT INTO history
SELECT c_id, c_d_id, c_w_id, c_d_id, c_w_id, '2026-01-01 00:00:00', 10.0, format('%018d', c_id)
FROM customer;

-- Each customer has one order of 5 to 15 lines. The last 90 orders of a district are not
-- delivered.
INSERT INTO orders
SELECT
  o.value, d.value, 1, o.value * 7 % 300 + 1, '2026-01-01 00:00:00',
  iif(o.value <= 210, o.value % 10 + 1, NULL), o.value * 7919 % 11 + 5, 1
FROM generate_series(1, 10) AS d, generate_series(1, 300) AS o;

INSERT INTO new_orders
SELECT o_id, o_d_id, o_w_id FROM orders WHERE o_carrier_id IS NULL;

INSERT INTO order_line
SELECT
  o_id, o_d_id, o_w_id, line.value,
  (o_id * 7919 + o_d_id * 104729 + line.value * 1299709) % 10000 + 1, 1,
  iif(o_carrier_id IS NULL, NULL, o_entry_d), 5,
  iif(o_carrier_id IS NULL, (o_id * 7919 + line.value) % 9999 / 100.0, 0.0),
  format('%024d', o_id)
FROM orders, generate_series(1, 15) AS line
WHERE line.value <= o_ol_cnt;
