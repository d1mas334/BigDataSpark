from contextlib import contextmanager

import psycopg2
from pyspark.sql import SparkSession

JDBC = "jdbc:postgresql://postgres:5432/sales"
OPTIONS = {"user": "lab", "password": "lab", "driver": "org.postgresql.Driver"}


def postgres():
    return psycopg2.connect(host="postgres", dbname="sales", user="lab", password="lab")


@contextmanager
def session(name):
    spark = (SparkSession.builder.appName(name)
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.ansi.enabled", "true")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        yield spark
    finally:
        spark.stop()


def read(spark, table):
    return spark.read.jdbc(JDBC, table, properties=OPTIONS)
