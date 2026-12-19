"""Job 1. Build a fresh PostgreSQL star, then publish it in one transaction."""
from contextlib import closing
from pathlib import Path

from pyspark.sql import Window, functions as F

from common import JDBC, OPTIONS, postgres, read, session


def build(spark, db):
    with db, db.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS star_build CASCADE; CREATE SCHEMA star_build")

    raw = read(spark, "public.mock_data")
    dimensions = {
        "customer": [c for c in raw.columns if c.startswith("customer_")],
        "seller": [c for c in raw.columns if c.startswith("seller_")],
        "store": [c for c in raw.columns if c.startswith("store_")],
        "supplier": [c for c in raw.columns if c.startswith("supplier_")],
        "product": ["product_name", "product_brand"],
        "variant": ["product_category", "pet_category", "product_weight", "product_color",
                    "product_size", "product_material", "product_description",
                    "product_release_date", "product_expiry_date"],
        "date": ["sale_date"],
    }

    # The mock IDs repeat between files. Rank only this small, fixed lab dataset.
    rows = raw.withColumn("sale_key", F.row_number().over(Window.orderBy("source_file", "id")))
    for name, attrs in dimensions.items():
        natural_key = [name + "_email"] if name + "_email" in attrs else attrs
        rows = rows.withColumn(name + "_key", F.dense_rank().over(Window.orderBy(*natural_key)))
    rows = rows.cache()

    def save(df, table):
        df.write.jdbc(JDBC, "star_build." + table, mode="error", properties=OPTIONS)
        print("Loaded", table, flush=True)

    for name, attrs in dimensions.items():
        dim = rows.select(name + "_key", *attrs).distinct()
        if name == "date":
            dim = dim.withColumn("sale_year", F.year("sale_date")).withColumn(
                "sale_month", F.month("sale_date"))
        save(dim, "dim_" + name)

    keys = [name + "_key" for name in dimensions]
    save(rows.select("sale_key", "source_file", F.col("id").alias("source_id"), *keys,
                     "sale_quantity", "sale_total_price", "product_price", "product_quantity",
                     "product_rating", "product_reviews"), "fact_sales")
    rows.unpersist()

    with db, db.cursor() as cur:
        for name in dimensions:
            cur.execute(f"ALTER TABLE star_build.dim_{name} ADD PRIMARY KEY ({name}_key)")
            cur.execute(f"""ALTER TABLE star_build.fact_sales
                ALTER COLUMN {name}_key SET NOT NULL,
                ADD FOREIGN KEY ({name}_key) REFERENCES star_build.dim_{name}""")
        cur.execute("""ALTER TABLE star_build.fact_sales ADD PRIMARY KEY (sale_key),
                       ADD UNIQUE (source_file, source_id),
                       ADD FOREIGN KEY (source_file, source_id) REFERENCES public.mock_data""")
        cur.execute("DROP SCHEMA IF EXISTS star CASCADE; ALTER SCHEMA star_build RENAME TO star")
        cur.execute(Path("/sql/check_star.sql").read_text())
        print("Verified star (rows, units, revenue):", cur.fetchone())


if __name__ == "__main__":
    with closing(postgres()) as db, session("sales-star") as spark:
        build(spark, db)
