"""Job 2. Aggregate the star with Spark SQL and export the six small result sets."""
import argparse
from pathlib import Path

from pyspark.sql import Window, functions as F

from common import read, session
from sinks import TARGETS, publish

# Within each grain row_id=1 is the first row in this ordering.
ORDER = {
    "products": ["sales_rank", "product_category"],
    "customers": ["revenue_rank", "customer_country"],
    "periods": ["sale_year", "sale_month"],
    "stores": ["revenue_rank", "store_country", "store_city"],
    "suppliers": ["revenue_rank", "supplier_country"],
    "quality": ["best_rank", "product_name", "product_brand"],
}


def compute(spark):
    for table in ("fact_sales", "dim_customer", "dim_product", "dim_variant",
                  "dim_date", "dim_store", "dim_supplier"):
        read(spark, "star." + table).createOrReplaceTempView(table)

    def query(name):
        return spark.sql(Path(f"/sql/{name}.sql").read_text())

    sales = query("sales").cache()
    sales.createOrReplaceTempView("sales")
    if sales.count() != 10000:
        raise ValueError("Expected 10000 joined sales")
    reports = {}
    for name, order in ORDER.items():
        df = query(name)
        if name == "products":
            df.cache().createOrReplaceTempView("products")
        window = Window.partitionBy("grain").orderBy(*order)
        df = df.withColumn("row_id", F.row_number().over(window))
        # Bounded by the lab dataset (10k sales). Keep all aggregations in Spark.
        rows = [r.asDict() for r in df.collect()]
        print(f"Spark: {name} = {len(rows)}", flush=True)
        reports[name] = rows
    return reports


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("targets", nargs="*", default=["clickhouse"])
    args = parser.parse_args()
    targets = list(TARGETS) if args.targets == ["all"] else args.targets
    if set(targets) - set(TARGETS):
        parser.error("Choose all or any of: " + ", ".join(TARGETS))
    with session("sales-reports") as spark:
        results = compute(spark)
    for target in targets:
        publish(target, results)
