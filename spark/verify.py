"""Independent check: PostgreSQL aggregates on raw data vs. every persisted report."""
import argparse
from contextlib import closing
from pathlib import Path

import psycopg2
from psycopg2.extras import RealDictCursor

from sinks import TARGETS, compare

# One query per level. PostgreSQL uses C ordering for the same tie-breaks as Spark.
METRICS = """count(*) AS orders, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue"""
ORDER_AVG = ", round(avg(sale_total_price), 2) AS avg_order"
PRODUCT = ", round(avg(product_rating), 4) AS avg_rating, sum(product_reviews) AS reviews"


def reference(cur):
    def group(grain, dimensions, order, extra="", rank=None):
        ranking = f", row_number() OVER w AS {rank}" if rank else ""
        cur.execute(f"""
            SELECT '{grain}' AS grain, row_number() OVER w AS row_id, sub.* {ranking}
            FROM (SELECT {dimensions}, {METRICS} {extra}
                  FROM mock_data GROUP BY {dimensions}) sub
            WINDOW w AS (ORDER BY {order})""")
        return cur.fetchall()

    products = group("product", "product_name, product_brand",
                     'units DESC, product_name COLLATE "C", product_brand COLLATE "C"',
                     PRODUCT, "sales_rank")
    categories = group("category", "product_category", 'product_category COLLATE "C"', PRODUCT)
    customers = group("customer", "customer_email, customer_first_name, customer_last_name, customer_country",
                      'revenue DESC, customer_email COLLATE "C"',
                      ORDER_AVG + ", count(DISTINCT customer_email) AS customer_count", "revenue_rank")
    countries = group("country", "customer_country", 'customer_country COLLATE "C"',
                      ORDER_AVG + ", count(DISTINCT customer_email) AS customer_count")
    stores = group("store", "store_name", 'revenue DESC, store_name COLLATE "C"', ORDER_AVG, "revenue_rank")
    cities = group("city", "store_country, store_city", 'store_country COLLATE "C", store_city COLLATE "C"', ORDER_AVG)
    markets = group("country", "store_country", 'store_country COLLATE "C"', ORDER_AVG)
    price = ", round(avg(product_price), 2) AS avg_price"
    suppliers = group("supplier", "supplier_name", 'revenue DESC, supplier_name COLLATE "C"', price, "revenue_rank")
    origins = group("country", "supplier_country", 'supplier_country COLLATE "C"', price)

    periods = []
    for grain in ("month", "year"):
        cur.execute(f"""
            WITH totals AS (
                SELECT date_trunc('{grain}', sale_date) AS dt, {METRICS} {ORDER_AVG}
                FROM mock_data GROUP BY 1
            ), lagged AS (
                SELECT *, lag(revenue) OVER (ORDER BY dt) AS previous_revenue FROM totals
            )
            SELECT '{grain}' AS grain, row_number() OVER (ORDER BY dt) AS row_id,
                   extract(year from dt)::int AS sale_year,
                   CASE WHEN '{grain}'='month' THEN extract(month from dt)::int END AS sale_month,
                   orders, units, revenue, avg_order, previous_revenue,
                   revenue - previous_revenue AS revenue_change,
                   round(100 * (revenue - previous_revenue) / nullif(previous_revenue, 0), 2) AS growth_pct
            FROM lagged""")
        periods.extend(cur.fetchall())

    cur.execute("""
        WITH stats AS (
            SELECT product_name, product_brand, round(avg(product_rating),4) AS avg_rating,
                   sum(product_reviews) AS reviews, sum(sale_quantity) AS units
            FROM mock_data GROUP BY product_name, product_brand
        )
        SELECT 'product' AS grain, *,
               row_number() OVER (ORDER BY avg_rating DESC, product_name COLLATE "C",
                                   product_brand COLLATE "C") AS row_id,
               dense_rank() OVER (ORDER BY avg_rating DESC) AS best_rank,
               dense_rank() OVER (ORDER BY avg_rating) AS worst_rank,
               dense_rank() OVER (ORDER BY reviews DESC) AS review_rank,
               round((corr(avg_rating, units) OVER ())::numeric,8)::float8 AS rating_units_corr
        FROM stats""")
    return {"products": products + categories, "customers": customers + countries,
            "periods": periods, "stores": stores + cities + markets, "suppliers": suppliers + origins,
            "quality": cur.fetchall()}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("targets", nargs="*", default=["clickhouse"])
    args = parser.parse_args()
    with closing(psycopg2.connect(host="postgres", dbname="sales", user="lab", password="lab")) as db:
        with db.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(Path("/sql/check_star.sql").read_text())
            print("PostgreSQL:", dict(cur.fetchone()))
            expected = reference(cur)
    for target in (TARGETS if args.targets == ["all"] else args.targets):
        with TARGETS[target]() as (_, read):
            for name, rows in expected.items():
                compare(name, rows, read(name))
                print(f"PASS {target}.{name}: {len(rows)} rows match raw data", flush=True)
