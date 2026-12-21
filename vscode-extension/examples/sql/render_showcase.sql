-- cQlite data rendering showcase. Run this script, then run each query below it
-- and flip between the Grid, Chart, Map and JSON tabs.

CREATE TABLE places (id INTEGER PRIMARY KEY, name TEXT, lat REAL, lon REAL, region TEXT, website TEXT, contact TEXT, accent TEXT);
INSERT INTO places VALUES (1, 'Pokhara', 28.2096, 83.9856, 'Gandaki', 'https://example.com/pokhara', 'info@pokhara.example', '#4e79a7');
INSERT INTO places VALUES (2, 'Kathmandu', 27.7172, 85.3240, 'Bagmati', 'https://example.com/kathmandu', 'info@kathmandu.example', '#f28e2b');
INSERT INTO places VALUES (3, 'Biratnagar', 26.4525, 87.2718, 'Koshi', 'https://example.com/biratnagar', 'info@biratnagar.example', '#59a14f');
INSERT INTO places VALUES (4, 'Lumbini', 27.4833, 83.2760, 'Lumbini', 'https://example.com/lumbini', 'info@lumbini.example', '#e15759');

CREATE TABLE sales (day TEXT, region TEXT, revenue REAL, cost REAL, orders INTEGER);
INSERT INTO sales VALUES ('2026-12-01', 'Gandaki', 1200.50, 700.00, 14);
INSERT INTO sales VALUES ('2026-12-02', 'Gandaki', 1480.00, 820.25, 17);
INSERT INTO sales VALUES ('2026-12-03', 'Gandaki', 1310.75, 760.00, 15);
INSERT INTO sales VALUES ('2026-12-04', 'Gandaki', 1725.00, 905.50, 21);
INSERT INTO sales VALUES ('2026-12-01', 'Bagmati', 2400.00, 1500.00, 30);
INSERT INTO sales VALUES ('2026-12-02', 'Bagmati', 2650.25, 1610.00, 33);
INSERT INTO sales VALUES ('2026-12-03', 'Bagmati', 2290.00, 1450.75, 28);
INSERT INTO sales VALUES ('2026-12-04', 'Bagmati', 3010.00, 1790.00, 38);

CREATE TABLE documents (id INTEGER PRIMARY KEY, title TEXT, payload TEXT, shape TEXT, embedding TEXT, active INTEGER, ref TEXT);
INSERT INTO documents VALUES (1, 'Order 1001', '{"customer":{"name":"Asha","tags":["vip","early"]},"lines":[{"sku":"A-1","qty":2},{"sku":"B-7","qty":1}],"paid":true}', '{"type":"Point","coordinates":[83.9856,28.2096]}', '[0.12,0.48,0.31,0.9,0.05,0.67]', 1, '123e4567-e89b-12d3-a456-426614174000');
INSERT INTO documents VALUES (2, 'Service area', '{"customer":{"name":"Binod","tags":[]},"lines":[],"paid":false}', '{"type":"Polygon","coordinates":[[[85.2,27.6],[85.5,27.6],[85.5,27.85],[85.2,27.85],[85.2,27.6]]]}', '[0.8,0.1,0.22,0.35,0.7,0.2]', 0, '223e4567-e89b-12d3-a456-426614174001');
INSERT INTO documents VALUES (3, 'Route', NULL, '{"type":"LineString","coordinates":[[83.98,28.2],[84.4,28.0],[85.3,27.7]]}', NULL, 1, NULL);

-- 1. Typed cells: urls, emails, colour swatches and numbers render as such.
SELECT name, website, contact, accent, lat, lon FROM places ORDER BY name;

-- 2. Map tab: lat and lon columns become pins.
SELECT name, region, lat, lon FROM places;

-- 3. Chart tab: a text column and numeric columns give a bar chart; a date gives a line.
SELECT region, SUM(revenue) AS revenue, SUM(cost) AS cost FROM sales GROUP BY region;
SELECT day, revenue, cost FROM sales WHERE region = 'Bagmati' ORDER BY day;

-- 4. JSON tree: click a payload cell to open it. GeoJSON cells also draw on the Map tab.
SELECT title, payload, active FROM documents;
SELECT title, shape FROM documents;

-- 5. Vectors draw a sparkline, UUIDs are shortened, NULL is shown as NULL.
SELECT title, embedding, ref FROM documents;
