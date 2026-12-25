"""Runs the queries in queries.sql and prints the results.

    python report.py
    python report.py moving_average
"""
import os
import re
import sys

import psycopg2


def load_queries(path="queries.sql"):
    text = open(path, encoding="utf-8").read()
    parts = re.split(r"^-- name: (\w+)\s*$", text, flags=re.M)
    return {name: sql.strip() for name, sql in zip(parts[1::2], parts[2::2])}


def run_query(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return [col.name for col in cur.description], cur.fetchall()


def print_table(columns, rows):
    cells = [columns] + [[str(value) for value in row] for row in rows]
    widths = [max(len(line[i]) for line in cells) for i in range(len(columns))]
    for n, line in enumerate(cells):
        print("  ".join(value.ljust(width) for value, width in zip(line, widths)))
        if n == 0:
            print("  ".join("-" * width for width in widths))


def main():
    url = os.environ.get("DATABASE_URL")
    if not url:
        sys.exit("Set DATABASE_URL first")
    queries = load_queries()
    wanted = sys.argv[1:] or list(queries)
    conn = psycopg2.connect(url)
    for name in wanted:
        print(f"\n== {name}")
        print_table(*run_query(conn, queries[name]))


if __name__ == "__main__":
    main()
