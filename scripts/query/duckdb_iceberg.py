import argparse
import subprocess
import sys
from pathlib import Path

import duckdb


ROOT_DIR = Path(__file__).resolve().parents[2]
TABLE_CHOICES = ("security_proc", "security_net", "security_file")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Query Sentinel Lake Iceberg tables in MinIO with DuckDB"
    )
    parser.add_argument(
        "--table",
        choices=TABLE_CHOICES,
        required=True,
        help="Canonical Iceberg table name",
    )
    parser.add_argument(
        "--customer-id",
        default="CUST01",
        help="Customer prefix to query",
    )
    parser.add_argument(
        "--db-path",
        default=":memory:",
        help="DuckDB database path",
    )
    parser.add_argument(
        "--metadata-s3-uri",
        default="",
        help="Explicit Iceberg metadata file URI. Skips auto-discovery when provided.",
    )
    parser.add_argument(
        "--sql",
        default="",
        help="Custom SQL to run against view sentinel_table",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=10,
        help="Default row limit when --sql is omitted",
    )
    parser.add_argument(
        "--describe",
        action="store_true",
        help="Show schema instead of rows",
    )
    parser.add_argument(
        "--output",
        choices=("table", "csv"),
        default="table",
        help="Output format",
    )
    return parser.parse_args()


def run_command(cmd: list[str], cwd: Path) -> str:
    completed = subprocess.run(
        cmd,
        cwd=cwd,
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0 and not completed.stdout.strip():
        raise RuntimeError(completed.stderr.strip() or f"command failed: {cmd}")
    return completed.stdout.strip()


def discover_latest_metadata_path(customer_id: str, table: str) -> str:
    metadata_dir = f"/data/security-lake/customer_id={customer_id}/bronze/{table}/metadata"
    script = f"ls {metadata_dir} 2>/dev/null"
    output = run_command(
        ["docker", "compose", "exec", "-T", "minio", "sh", "-lc", script],
        ROOT_DIR,
    )
    if not output:
        raise RuntimeError(
            f"latest metadata file not found for customer_id={customer_id} table={table}"
        )
    metadata_files = []
    for line in output.splitlines():
        line = line.strip()
        if not line.startswith("v") or not line.endswith(".metadata.json"):
            continue
        version_str = line[1:].split(".", 1)[0]
        if version_str.isdigit():
            metadata_files.append((int(version_str), line))
    if not metadata_files:
        raise RuntimeError(
            f"latest metadata file not found for customer_id={customer_id} table={table}"
        )
    _, latest_file = max(metadata_files)
    return f"{metadata_dir}/{latest_file}"


def container_path_to_s3_uri(container_path: str) -> str:
    prefix = "/data/"
    if not container_path.startswith(prefix):
        raise RuntimeError(f"unexpected MinIO container path: {container_path}")
    return f"s3://{container_path[len(prefix):]}"


def configure_connection(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute("INSTALL httpfs")
    conn.execute("LOAD httpfs")
    conn.execute("INSTALL iceberg")
    conn.execute("LOAD iceberg")
    conn.execute("SET s3_region='us-east-1'")
    conn.execute("SET s3_access_key_id='admin'")
    conn.execute("SET s3_secret_access_key='password123'")
    conn.execute("SET s3_endpoint='localhost:9000'")
    conn.execute("SET s3_url_style='path'")
    conn.execute("SET s3_use_ssl=false")


def build_query(metadata_s3_uri: str, sql: str, describe: bool, limit: int) -> str:
    base = f"iceberg_scan('{metadata_s3_uri}')"
    if describe:
        return f"DESCRIBE SELECT * FROM {base}"
    if sql:
        return sql
    return f"SELECT * FROM {base} LIMIT {limit}"


def print_rows(result: duckdb.DuckDBPyConnection, output: str) -> None:
    if output == "csv":
        rows = result.fetchall()
        columns = [desc[0] for desc in result.description]
        print(",".join(columns))
        for row in rows:
            print(",".join("" if value is None else str(value) for value in row))
        return

    try:
        print(result.df().to_string(index=False))
    except Exception:
        rows = result.fetchall()
        columns = [desc[0] for desc in result.description]
        print("\t".join(columns))
        for row in rows:
            print("\t".join("" if value is None else str(value) for value in row))


def main() -> None:
    args = parse_args()
    metadata_s3_uri = args.metadata_s3_uri
    if not metadata_s3_uri:
        metadata_path = discover_latest_metadata_path(args.customer_id, args.table)
        metadata_s3_uri = container_path_to_s3_uri(metadata_path)

    conn = duckdb.connect(args.db_path)
    try:
        configure_connection(conn)
        if args.sql:
            conn.execute(
                f"CREATE OR REPLACE VIEW sentinel_table AS SELECT * FROM iceberg_scan('{metadata_s3_uri}')"
            )
        query = build_query(metadata_s3_uri, args.sql, args.describe, args.limit)
        result = conn.execute(query)
        print(f"-- metadata: {metadata_s3_uri}", file=sys.stderr)
        print_rows(result, args.output)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
