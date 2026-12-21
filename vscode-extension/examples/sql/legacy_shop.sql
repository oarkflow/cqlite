-- A plain SQL shop. legacy.sambandha adopts these tables into a Sambandha model.
CREATE TABLE customers (id INTEGER PRIMARY KEY, email TEXT, name TEXT);
CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, total INTEGER);
INSERT INTO customers VALUES (1, 'ada@mail.example', 'Ada');
INSERT INTO customers VALUES (2, 'bob@mail.example', 'Bob');
INSERT INTO orders VALUES (1, 1, 30);
INSERT INTO orders VALUES (2, 1, 20);
INSERT INTO orders VALUES (3, 2, 5);
