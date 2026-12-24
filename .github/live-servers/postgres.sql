-- The part of the "feature lab" schemas that the driver's live tests read.
CREATE SCHEMA zqlz_lab;
CREATE TYPE zqlz_lab.currency_amount AS (currency text, amount numeric(12, 2));
CREATE TABLE zqlz_lab.customers (id int PRIMARY KEY, name text NOT NULL);
CREATE TABLE zqlz_lab.orders (
    id int PRIMARY KEY,
    customer_id int NOT NULL REFERENCES zqlz_lab.customers (id)
);
CREATE TABLE zqlz_lab.documents (id int PRIMARY KEY, body jsonb);
CREATE TABLE zqlz_lab.products (id int PRIMARY KEY, price zqlz_lab.currency_amount);
INSERT INTO zqlz_lab.products VALUES (1, ROW('EUR', 12.5)), (2, NULL);

CREATE SCHEMA zqlz_weird_names;
CREATE TABLE zqlz_weird_names."select" ("from" int PRIMARY KEY);
