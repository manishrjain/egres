#!/usr/bin/env python3
# Copyright 2026 Manish R Jain
# SPDX-License-Identifier: Apache-2.0

"""Rows for scripts/manual.sh: multi-row INSERTs for one table over an
id range, to pipe through psql.

    manual_rows.py TABLE FIRST LAST [--customers N] [--products N]
                   [--orders N] [--rows-per-stmt N]

The rows are a function of their ids and the sizes given, so two
loads with the same arguments hold the same data, and a slice can be
regenerated on its own. `--ddl` prints the schema instead.
"""

import argparse
import random
import sys

DDL = """\
CREATE TABLE customers (
  id int8 PRIMARY KEY,
  name text,
  region int4,
  vip bool
);
CREATE TABLE products (
  id int8 PRIMARY KEY,
  name text,
  category int4,
  price int8
);
CREATE TABLE orders (
  id int8 PRIMARY KEY,
  customer_id int8,
  day int4,
  status int4,
  amount int8
);
CREATE INDEX orders_customer ON orders (customer_id);
CREATE INDEX orders_day ON orders (day);
CREATE TABLE order_items (
  id int8 PRIMARY KEY,
  order_id int8,
  product_id int8,
  qty int4,
  price int8
);
CREATE INDEX order_items_order ON order_items (order_id);
CREATE INDEX order_items_product ON order_items (product_id);
"""

REGIONS = 50
CATEGORIES = 100
DAYS = 730


def customer(rid, r, a):
    vip = "true" if r.random() < 0.05 else "false"
    return f"({rid}, 'customer-{rid}', {r.randrange(1, REGIONS + 1)}, {vip})"


def product(rid, r, a):
    return (f"({rid}, 'product-{rid}', {r.randrange(1, CATEGORIES + 1)}, "
            f"{r.randrange(100, 100_000)})")


def order(rid, r, a):
    # One order in a hundred names no customer, so a LEFT JOIN has
    # rows to NULL-extend and an INNER JOIN rows to drop.
    cust = 0 if r.random() < 0.01 else r.randrange(1, a.customers + 1)
    return (f"({rid}, {cust}, {r.randrange(1, DAYS + 1)}, "
            f"{r.randrange(0, 4)}, {r.randrange(100, 100_000)})")


def order_item(rid, r, a):
    # Items 2k-1 and 2k belong to order k, so every order has two
    # while the items are at most twice the orders.
    order_id = (rid - 1) // 2 % a.orders + 1
    return (f"({rid}, {order_id}, {r.randrange(1, a.products + 1)}, "
            f"{r.randrange(1, 6)}, {r.randrange(100, 100_000)})")


TABLES = {
    "customers": ("INSERT INTO customers (id, name, region, vip) VALUES",
                  customer),
    "products": ("INSERT INTO products (id, name, category, price) VALUES",
                 product),
    "orders": ("INSERT INTO orders (id, customer_id, day, status, amount) "
               "VALUES", order),
    "order_items": ("INSERT INTO order_items (id, order_id, product_id, "
                    "qty, price) VALUES", order_item),
}


def emit(a, out):
    insert, row = TABLES[a.table]
    rid = a.first
    while rid <= a.last:
        hi = min(rid + a.rows_per_stmt - 1, a.last)
        # One generator per statement, seeded by table and first id:
        # the rows depend on nothing but the arguments.
        r = random.Random(f"{a.table}:{rid}")
        out.write(insert + "\n")
        out.write(",\n".join(row(i, r, a) for i in range(rid, hi + 1)))
        out.write(";\n")
        rid = hi + 1


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("table", nargs="?", choices=sorted(TABLES))
    p.add_argument("first", nargs="?", type=int)
    p.add_argument("last", nargs="?", type=int)
    p.add_argument("--customers", type=int, default=1_000_000)
    p.add_argument("--products", type=int, default=200_000)
    p.add_argument("--orders", type=int, default=10_000_000)
    p.add_argument("--rows-per-stmt", type=int, default=500)
    p.add_argument("--ddl", action="store_true")
    a = p.parse_args()
    if a.ddl:
        sys.stdout.write(DDL)
        return
    if a.table is None or a.first is None or a.last is None:
        p.error("TABLE FIRST LAST are required without --ddl")
    emit(a, sys.stdout)


if __name__ == "__main__":
    main()
