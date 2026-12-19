"""Native clients for the six bounded Spark SQL results. All names are internal."""
import json
from contextlib import contextmanager
from decimal import Decimal
from urllib.request import Request, urlopen
from urllib.error import HTTPError

from bson import Decimal128
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.policies import DCAwareRoundRobinPolicy
from neo4j import GraphDatabase
from pymongo import MongoClient
from redis import Redis


def key(row):
    return f"{row['grain']}:{row['row_id']}"


def types(rows):
    return {col: type(next(r[col] for r in rows if r[col] is not None)) for col in rows[0]}


def native(row, convert=float):
    return {k: convert(v) if isinstance(v, Decimal) else v for k, v in row.items()}


def ch(sql, data=""):
    request = Request("http://clickhouse:8123/?database=sales",
                      data=(sql + "\n" + data).encode(),
                      headers={"X-ClickHouse-User": "lab", "X-ClickHouse-Key": "lab"})
    try:
        with urlopen(request, timeout=90) as response:
            return response.read().decode()
    except HTTPError as exc:
        raise RuntimeError(exc.read().decode()) from exc


@contextmanager
def clickhouse():
    def write(name, rows):
        mapping = {str: "String", int: "Int64", float: "Float64", Decimal: "Decimal(20, 2)"}
        fields = []
        for col, dtype in types(rows).items():
            sql_type = "Decimal(10, 4)" if col == "avg_rating" else mapping[dtype]
            if any(r[col] is None for r in rows):
                sql_type = f"Nullable({sql_type})"
            fields.append(f"`{col}` {sql_type}")
        # Publish each table only after the replacement has been loaded.
        ch(f"DROP TABLE IF EXISTS {name}_build SYNC")
        ch(f"CREATE TABLE {name}_build ({', '.join(fields)}) ENGINE=MergeTree ORDER BY (grain,row_id)")
        data = "\n".join(json.dumps(r, default=str, ensure_ascii=False) for r in rows)
        ch(f"INSERT INTO {name}_build FORMAT JSONEachRow", data)
        if ch(f"EXISTS TABLE {name}").strip() == "1":
            ch(f"EXCHANGE TABLES {name} AND {name}_build")
            ch(f"DROP TABLE {name}_build SYNC")
        else:
            ch(f"RENAME TABLE {name}_build TO {name}")

    def read(name):
        data = ch(f"SELECT * FROM {name} SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow")
        return [json.loads(line) for line in data.splitlines()]

    yield write, read


@contextmanager
def cassandra():
    cluster = Cluster(["cassandra"], protocol_version=4, load_balancing_policy=DCAwareRoundRobinPolicy())
    try:
        db = cluster.connect()
        def write(name, rows):
            db.execute("""CREATE KEYSPACE IF NOT EXISTS sales WITH replication =
                          {'class': 'SimpleStrategy', 'replication_factor': 1}""")
            mapping = {str: "text", int: "bigint", float: "double", Decimal: "decimal"}
            fields = ", ".join(f'"{c}" {mapping[t]}' for c, t in types(rows).items())
            db.execute(f"""CREATE TABLE IF NOT EXISTS sales.{name}
                           ({fields}, PRIMARY KEY (grain, row_id))""")
            db.execute(f"TRUNCATE sales.{name}", timeout=60)
            cols = ", ".join(f'"{c}"' for c in rows[0])
            tokens = ", ".join("?" for _ in rows[0])
            stmt = db.prepare(f"INSERT INTO sales.{name} ({cols}) VALUES ({tokens})")
            execute_concurrent_with_args(db, stmt, [tuple(r.values()) for r in rows],
                                         concurrency=32, raise_on_first_error=True)

        def read(name):
            return [r._asdict() for r in db.execute(f"SELECT * FROM sales.{name}", timeout=60)]

        yield write, read
    finally:
        cluster.shutdown()


@contextmanager
def mongodb():
    with MongoClient("mongodb://mongodb:27017", serverSelectionTimeoutMS=10000) as client:
        def write(name, rows):
            tmp = client.sales[name + "_build"]
            tmp.drop()
            tmp.insert_many([dict(native(r, Decimal128), _id=key(r)) for r in rows])
            tmp.rename(name, dropTarget=True)

        def read(name):
            return [{k: v.to_decimal() if isinstance(v, Decimal128) else v for k, v in r.items()}
                    for r in client.sales[name].find({}, {"_id": 0})]

        yield write, read


@contextmanager
def neo4j():
    with GraphDatabase.driver("bolt://neo4j:7687", auth=("neo4j", "labpassword")) as driver, \
            driver.session() as db:
        def write(name, rows):
            db.run(f"""CREATE CONSTRAINT sales_{name} IF NOT EXISTS
                       FOR (n:{name}) REQUIRE (n.grain, n.row_id) IS UNIQUE""").consume()
            with db.begin_transaction() as tx:
                tx.run(f"MATCH (n:SalesReport:{name}) DETACH DELETE n").consume()
                for start in range(0, len(rows), 1000):
                    tx.run(f"UNWIND $batch AS r CREATE (n:SalesReport:{name}) SET n = r",
                           batch=[native(r) for r in rows[start:start+1000]]).consume()
                if name == "quality":
                    tx.run("""MATCH (p:SalesReport:products {grain:'product'}), (q:SalesReport:quality)
                              WHERE p.product_name=q.product_name AND p.product_brand=q.product_brand
                              CREATE (p)-[:HAS_QUALITY]->(q)""").consume()
                tx.commit()

        def read(name):
            return [record["r"] for record in db.run(f"MATCH (n:SalesReport:{name}) RETURN properties(n) AS r")]

        yield write, read


@contextmanager
def valkey():
    with Redis(host="valkey", decode_responses=True) as db:
        def write(name, rows):
            dest = "sales:" + name
            tmp = dest + ":build"
            with db.pipeline() as pipe:
                pipe.delete(tmp)
                pipe.hset(tmp, mapping={key(r): json.dumps(native(r), ensure_ascii=False) for r in rows})
                pipe.rename(tmp, dest)
                pipe.execute()

        def read(name):
            return [json.loads(v) for v in db.hvals("sales:" + name)]

        yield write, read


TARGETS = {"clickhouse": clickhouse, "mongodb": mongodb, "valkey": valkey,
           "neo4j": neo4j, "cassandra": cassandra}


def compare(name, expected, actual):
    indexed = {key(r): r for r in actual}
    if len(indexed) != len(expected) or len(actual) != len(expected):
        raise ValueError(f"{name}: expected {len(expected)} unique rows, got {len(indexed)}/{len(actual)}")
    for row in expected:
        stored = indexed[key(row)]
        for col, value in row.items():
            other = stored.get(col)  # Neo4j omits null properties.
            if isinstance(value, Decimal) and other is not None:
                other = Decimal(str(other))
            if value != other:
                raise ValueError(f"{name} {key(row)} {col}: expected {value}, got {other}")


def publish(target, reports):
    with TARGETS[target]() as (write, read):
        for name, rows in reports.items():
            write(name, rows)
            compare(name, rows, read(name))
            print(f"OK {target}.{name}: {len(rows)} rows verified", flush=True)
