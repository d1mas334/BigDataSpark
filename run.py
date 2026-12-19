"""Run from any directory with Python 3 and Docker Compose v2+."""
import argparse
import subprocess
from pathlib import Path


def compose(*args):
    cmd = ["docker", "compose", *args]
    print("+", *cmd, flush=True)
    subprocess.run(cmd, check=True, cwd=Path(__file__).resolve().parent)


def reports(target):
    compose("run", "--rm", "-T", "spark", "/app/reports.py", target)
    compose("run", "--rm", "-T", "--entrypoint", "python3", "spark", "/app/verify.py", target)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--core", action="store_true", help="Run PostgreSQL, Spark and ClickHouse only")
    mode.add_argument("--sequential", action="store_true", help="Start and stop bonus databases in turn")
    args = parser.parse_args()
    compose("build", "spark")
    compose("up", "-d", "--wait", "postgres")
    compose("run", "--rm", "-T", "spark", "/app/star.py")
    if args.core or args.sequential:
        compose("up", "-d", "--wait", "clickhouse")
        reports("clickhouse")
        if args.sequential:
            for target in ("mongodb", "valkey", "neo4j", "cassandra"):
                compose("up", "-d", "--wait", target)
                reports(target)
                compose("stop", target)
    else:
        compose("--profile", "bonus", "up", "-d", "--wait")
        reports("all")
    print("All requested reports verified.")


if __name__ == "__main__":
    main()
