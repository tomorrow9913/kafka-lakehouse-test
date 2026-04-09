import unittest
from pathlib import Path

from jsonschema import Draft202012Validator

import scripts.python.security_direct_bridge as security_direct_bridge


class SchemaLayoutTest(unittest.TestCase):
    def test_security_direct_bridge_uses_reorganized_schema_paths(self) -> None:
        root = Path(__file__).resolve().parents[1]
        expected = {
            "process": (
                root / "schemas" / "raw" / "json" / "process.schema.json",
                root / "schemas" / "canonical" / "avro" / "security_proc.avsc",
            ),
            "network": (
                root / "schemas" / "raw" / "json" / "network.schema.json",
                root / "schemas" / "canonical" / "avro" / "security_net.avsc",
            ),
            "file": (
                root / "schemas" / "raw" / "json" / "file.schema.json",
                root / "schemas" / "canonical" / "avro" / "security_file.avsc",
            ),
        }

        for profile, (validation_path, serializer_path) in expected.items():
            with self.subTest(profile=profile):
                config = security_direct_bridge.EVENT_PROFILE_CONFIG[profile]
                self.assertEqual(config["validation_schema"], validation_path)
                self.assertEqual(config["serializer_schema"], serializer_path)

    def test_raw_example_samples_use_reorganized_names(self) -> None:
        root = Path(__file__).resolve().parents[1]
        expected_files = [
            root / "schemas" / "examples" / "raw-process.sample.json",
            root / "schemas" / "examples" / "raw-network.sample.json",
            root / "schemas" / "examples" / "raw-file.sample.json",
        ]

        for sample_file in expected_files:
            with self.subTest(sample_file=sample_file.name):
                self.assertTrue(sample_file.exists(), sample_file)

    def test_go_direct_producer_example_scaffold_exists(self) -> None:
        root = Path(__file__).resolve().parents[1]
        expected_files = [
            root / "examples" / "go" / "producer-direct-canonical" / "README.md",
            root / "examples" / "go" / "producer-direct-canonical" / "go.mod",
            root / "examples" / "go" / "producer-direct-canonical" / ".env.example",
            root
            / "examples"
            / "go"
            / "producer-direct-canonical"
            / "cmd"
            / "producer"
            / "main.go",
        ]

        for example_file in expected_files:
            with self.subTest(example_file=example_file.name):
                self.assertTrue(example_file.exists(), example_file)

    def test_build_canonical_record_adds_required_envelope_fields(self) -> None:
        payload = {
            "ts": 1772431990178184131,
            "time": "2026-03-02 06:13:10.178184131",
            "metadata": {
                "node": "k8s-worker1",
                "namespace": "default",
                "owner_kind": "Pod",
                "owner_name": "test-pod",
                "pod": "test-pod",
                "pod_uid": "ac798073-0258-4200-8711-bd2cbe576ca8",
                "container": "test-pod",
                "container_id": "containerd://083ddd09947b884538788cf94da222fa3f6f0fb67ff7a2675e8d0b5063f5dfd4",
            },
            "payload": {
                "event": {
                    "event_name": "sched_process_fork",
                    "login_uid": -1,
                    "ppid": 2965,
                    "pid": 28439,
                    "tid": 28439,
                    "uid": 0,
                    "gid": 0,
                    "start_time": 57320594818541,
                    "parent_start_time": 609120780221,
                    "comm": "bash",
                    "ret": 0,
                },
                "proc": {
                    "child_pid": 28978,
                    "child_start_time": 58210937991932,
                },
            },
        }

        record = security_direct_bridge.build_canonical_record(
            target_topic="security_proc",
            profile="process",
            payload=payload,
            source_topic="test-process-events",
            partition=0,
            offset=123,
            ingest_run_id="test-run",
        )

        self.assertEqual(
            set(record.keys()),
            {
                "event_key",
                "ingest_id",
                "ingest_run_id",
                "event_time",
                "schema_version",
                "raw_time",
                "metadata",
                "payload",
            },
        )
        self.assertEqual(record["ingest_id"], "test-process-events:0:123")
        self.assertEqual(record["ingest_run_id"], "test-run")
        self.assertEqual(record["schema_version"], 1)
        self.assertEqual(record["event_time"], 1772431990178184131)
        self.assertEqual(record["raw_time"], "2026-03-02 06:13:10.178184131")

    def test_build_canonical_record_normalizes_sparse_network_payload(self) -> None:
        payload = {
            "ts": 1772877307743958536,
            "time": "2026-03-07 09:55:07.743958536",
            "metadata": {
                "node": "k8s-master",
                "namespace": "kube-system",
                "app_label": "kube-dns",
                "owner_kind": "Deployment",
                "owner_name": "coredns",
                "pod": "coredns-674b8bbfcf-sbx8n",
                "pod_uid": "97d02e67-8cd6-449f-9231-61be1c1f3fcd",
                "container": "coredns",
                "container_id": "containerd://dbfc8ecbedaa9fe4ab64017aaf0ffb7d2db2aa37731dd3eabe78ccaabd75693a",
            },
            "payload": {
                "event": {
                    "event_name": "connect",
                    "login_uid": -1,
                    "ppid": 2659,
                    "pid": 2759,
                    "tid": 4466,
                    "uid": 65532,
                    "gid": 65532,
                    "start_time": 2001440240947,
                    "parent_start_time": 24102920104,
                    "ret": -115,
                },
                "net": {
                    "sock_id": 18446619918962185024,
                    "sock_start_time": 444725439732727,
                    "address_family": 2,
                    "destination": {
                        "ip": "0.0.0.0",
                        "port": 8080,
                        "endpoint": "0.0.0.0:8080",
                    },
                },
            },
        }

        record = security_direct_bridge.build_canonical_record(
            target_topic="security_net",
            profile="network",
            payload=payload,
            source_topic="test-network-events",
            partition=6,
            offset=315,
            ingest_run_id="test-run",
        )

        self.assertEqual(record["metadata"]["namespace"], "kube-system")
        self.assertNotIn("app_label", record["metadata"])
        self.assertEqual(record["payload"]["event"]["comm"], "")
        self.assertEqual(record["payload"]["net"]["proto"], "")
        self.assertEqual(record["payload"]["net"]["bytes"], 0)
        self.assertEqual(record["payload"]["net"]["source"]["ip"], "")
        self.assertEqual(record["payload"]["net"]["source"]["port"], 0)

    def test_network_raw_schema_accepts_observed_extra_metadata_and_sparse_net(self) -> None:
        root = Path(__file__).resolve().parents[1]
        schema = security_direct_bridge.load_json(
            root / "schemas" / "raw" / "json" / "network.schema.json"
        )
        validator = Draft202012Validator(schema)
        payload = {
            "ts": 1772877307743958536,
            "time": "2026-03-07 09:55:07.743958536",
            "metadata": {
                "node": "k8s-master",
                "namespace": "kube-system",
                "app_label": "kube-dns",
            },
            "payload": {
                "event": {
                    "event_name": "connect",
                    "login_uid": -1,
                    "ppid": 2659,
                    "pid": 2759,
                    "tid": 4466,
                    "uid": 65532,
                    "gid": 65532,
                    "start_time": 2001440240947,
                    "parent_start_time": 24102920104,
                    "ret": -115,
                },
                "net": {
                    "sock_id": 18446619918962185024,
                    "sock_start_time": 444725439732727,
                    "address_family": 2,
                    "destination": {
                        "ip": "0.0.0.0",
                        "port": 8080,
                        "endpoint": "0.0.0.0:8080",
                    },
                },
            },
        }

        validator.validate(payload)

    def test_network_raw_schema_accepts_missing_destination_and_endpoint_ports(self) -> None:
        root = Path(__file__).resolve().parents[1]
        schema = security_direct_bridge.load_json(
            root / "schemas" / "raw" / "json" / "network.schema.json"
        )
        validator = Draft202012Validator(schema)
        payload = {
            "ts": 1772568799383773583,
            "time": "2026-03-03 20:13:19.383773583",
            "metadata": {
                "node": "k8s-worker2",
                "namespace": "kube-system",
                "app_label": "cilium-agent",
            },
            "payload": {
                "event": {
                    "event_name": "raw_recvmsg",
                    "login_uid": -1,
                    "ppid": 1290,
                    "pid": 1634,
                    "tid": 1634,
                    "uid": 0,
                    "gid": 0,
                    "start_time": 123,
                    "parent_start_time": 45,
                    "ret": 80,
                },
                "net": {
                    "sock_id": 18446619918962185024,
                    "sock_start_time": 444725439732727,
                    "address_family": 2,
                    "source": {
                        "ip": "10.0.0.1",
                        "endpoint": "10.0.0.1",
                    },
                },
            },
        }

        validator.validate(payload)


if __name__ == "__main__":
    unittest.main()
