import unittest

import scripts.query.duckdb_iceberg as duckdb_iceberg


class DuckDBIcebergQueryTest(unittest.TestCase):
    def test_container_path_to_s3_uri(self) -> None:
        container_path = (
            "/data/security-lake/customer_id=CUST01/bronze/security_net/metadata/v4.metadata.json"
        )
        self.assertEqual(
            duckdb_iceberg.container_path_to_s3_uri(container_path),
            "s3://security-lake/customer_id=CUST01/bronze/security_net/metadata/v4.metadata.json",
        )

    def test_build_query_default_limit(self) -> None:
        query = duckdb_iceberg.build_query(
            "s3://security-lake/customer_id=CUST01/bronze/security_proc/metadata/v2.metadata.json",
            "",
            False,
            25,
        )
        self.assertEqual(
            query,
            "SELECT * FROM iceberg_scan('s3://security-lake/customer_id=CUST01/bronze/security_proc/metadata/v2.metadata.json') LIMIT 25",
        )

    def test_build_query_describe(self) -> None:
        query = duckdb_iceberg.build_query("s3://bucket/meta.json", "", True, 10)
        self.assertEqual(query, "DESCRIBE SELECT * FROM iceberg_scan('s3://bucket/meta.json')")

    def test_build_query_custom_sql(self) -> None:
        query = duckdb_iceberg.build_query(
            "s3://bucket/meta.json",
            "SELECT count(*) FROM sentinel_table",
            False,
            10,
        )
        self.assertEqual(query, "SELECT count(*) FROM sentinel_table")


if __name__ == "__main__":
    unittest.main()
