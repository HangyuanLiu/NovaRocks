#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET


HMS = Path(__file__).resolve().parents[1]
ROOT = HMS.parents[1]


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


config = load_module("hms_config", HMS / "generate-config.py")
fixture = load_module("hms_fixture", ROOT / "tests/sql/fixtures/iceberg-hms/fixture.py")
hive = load_module("ordinary_hive", ROOT / "tests/sql/fixtures/hive/fixture.py")
env_values = load_module("hms_env", ROOT / "docker/iceberg-rest/trino_fixture.py").env_values

SHARED_ENV = {
    "NOVA_ENV_OBJECT_STORE_KIND": "minio",
    "NOVA_ENV_COMPOSE_PROJECT": "nr-fixture-shared",
    "NOVA_ENV_COMPOSE_NETWORK": "nr-fixture-shared_iceberg_net",
    "NOVA_ENV_REST_SERVER_WAREHOUSE_URI": "s3://warehouse/shared/rest",
    "AWS_S3_ACCESS_KEY_ID": "fixture-user",
    "AWS_S3_SECRET_ACCESS_KEY": "fixture-&-secret",
    "NOVAROCKS_SPARK_S3_ENDPOINT": "http://minio:9000",
}
WAREHOUSE = SHARED_ENV["NOVA_ENV_REST_SERVER_WAREHOUSE_URI"] + "/hms"


class HiveFixtureTest(unittest.TestCase):
    def test_render_shared_network_warehouse_and_client_configs(self):
        with tempfile.TemporaryDirectory() as temporary, patch.dict(os.environ, SHARED_ENV, clear=True):
            output = Path(temporary)
            image = "fixture/hms:test"
            config.generate(output, image)
            compose_env = (output / "compose.env").read_text()
            self.assertIn(f'HMS_IMAGE="{image}"', compose_env)
            self.assertIn('NOVA_ENV_HMS_PORT="28005"', compose_env)
            self.assertIn('NOVA_HMS_SHARED_NETWORK="nr-fixture-shared_iceberg_net"', compose_env)
            self.assertIn('NOVA_HMS_WAREHOUSE="s3a://warehouse/shared/rest/hms"', compose_env)
            core = ET.parse(output / "core-site.xml")
            props = {p.findtext("name"): p.findtext("value") for p in core.findall("property")}
            self.assertEqual(props["fs.s3a.secret.key"], SHARED_ENV["AWS_S3_SECRET_ACCESS_KEY"])
            defaults = (output / "spark-hms-defaults.conf").read_text()
            self.assertIn("spark.sql.catalog.hms_catalog.uri thrift://hms:9083", defaults)
            self.assertIn(f"spark.sql.catalog.hms_catalog.warehouse {WAREHOUSE}", defaults)
            env = (output / "env.sh").read_text()
            self.assertIn("NOVAROCKS_ICEBERG_HMS_URI=thrift://127.0.0.1:28005", env)
            self.assertIn("NOVA_ENV_HIVE_COMPOSE_PROJECT=nr-fixture-hms", env)
            self.assertIn("NOVA_ENV_HIVE_COMPOSE_SERVICE=hms", env)
            self.assertIn("NOVAROCKS_HIVE_CONTAINER_URI=thrift://hms:9083", env)
            self.assertEqual(env_values(output / "env.sh")["NOVA_ENV_HIVE_COMPOSE_FILE"], str(HMS / "compose.yml"))
            self.assertFalse((output / "compose.yml").exists())
            self.assertEqual((output / "core-site.xml").stat().st_mode & 0o777, 0o644)

    def test_independent_project_uses_its_own_service_and_port(self):
        with tempfile.TemporaryDirectory() as temporary, patch.dict(os.environ, SHARED_ENV, clear=True):
            output = Path(temporary).resolve() / "other hms"
            config.main(["--image", "fixture/hms:test", "--project", "hms-test-313",
                         "--port", "28105", "--output", str(output)])
            env = env_values(output / "env.sh")
            self.assertEqual(env["NOVA_ENV_HIVE_COMPOSE_PROJECT"], "hms-test-313")
            self.assertEqual(env["NOVA_ENV_HIVE_COMPOSE_SERVICE"], "hms-test-313")
            self.assertEqual(env["NOVA_ENV_HIVE_COMPOSE_FILE"], str(output / "compose.yml"))
            self.assertEqual(env["NOVA_ENV_HIVE_COMPOSE_ENV"], str(output / "compose.env"))
            self.assertIn('NOVA_ENV_HMS_PORT="28105"', (output / "compose.env").read_text())
            self.assertEqual((output / "compose.yml").read_text(),
                             (HMS / "compose.yml").read_text().replace("\n  hms:\n", "\n  hms-test-313:\n"))
            self.assertEqual(env["NOVAROCKS_HIVE_CONTAINER_URI"], "thrift://hms-test-313:9083")
            self.assertEqual(env["NOVAROCKS_ICEBERG_HMS_URI"], "thrift://127.0.0.1:28105")
            self.assertIn("spark.sql.catalog.hms_catalog.uri thrift://hms-test-313:9083",
                          Path(env["NOVAROCKS_SPARK_HMS_DEFAULTS"]).read_text())
            os.environ.update(env, AWS_S3_ENDPOINT="http://127.0.0.1:28000")
            self.assertEqual(hive.endpoints()["hms"], "thrift://hms-test-313:9083")
            self.assertEqual(hive.hms_command(None), [
                "docker", "compose", "--env-file", str(output / "compose.env"),
                "-p", "hms-test-313", "-f", str(output / "compose.yml"), "exec", "-T", "hms-test-313",
            ])

    def test_independent_project_cannot_overwrite_default_output(self):
        with tempfile.TemporaryDirectory() as temporary, patch.dict(os.environ, SHARED_ENV, clear=True):
            shared = Path(temporary) / "local"
            alias = Path(temporary) / "alias"
            config.generate(shared, "fixture/hms:shared")
            alias.symlink_to(shared, target_is_directory=True)
            before = {file.name: file.read_bytes() for file in shared.iterdir()}
            with patch.object(config, "DEFAULT_OUTPUT", shared):
                for options in ([], ["--output", str(shared)], ["--output", str(alias)]):
                    with self.subTest(options=options), patch("sys.stderr", new_callable=io.StringIO) as error:
                        with self.assertRaises(SystemExit):
                            config.main(["--image", "fixture/hms:test", "--project", "other-hms",
                                         "--port", "28105", *options])
                        self.assertIn("--output", error.getvalue())
            self.assertEqual({file.name: file.read_bytes() for file in shared.iterdir()}, before)

    def test_invalid_names_and_ports_are_rejected_before_writing(self):
        with tempfile.TemporaryDirectory() as temporary, patch.dict(os.environ, SHARED_ENV, clear=True):
            output = Path(temporary) / "independent"
            for project in ("bad_label", "-hms", "hms-", "HMS", "a" * 64, "hms", "nr-fixture-hms-hms-1",
                            "nr-fixture-shared", "minio", "spark", "rest-mv"):
                with self.subTest(project=project), self.assertRaisesRegex(ValueError, "--project"):
                    config.generate(output, "fixture/hms:test", project=project, port=28105)
            for port in (0, -1, 65536, 28005):
                with self.subTest(port=port), self.assertRaisesRegex(ValueError, "--port"):
                    config.generate(output, "fixture/hms:test", project="other-hms", port=port)
            self.assertFalse(output.exists())

    def test_spark_uses_the_selected_compose_and_original_program(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary)
            defaults = output / "spark-defaults.conf"
            defaults.write_text("spark.app.name hms-tests\n")
            hms_defaults = output / "spark-hms-defaults.conf"
            hms_defaults.write_text("spark.sql.catalog.hms_catalog.type hive\n")
            env = {**SHARED_ENV,
                   "NOVA_ENV_COMPOSE_FILE": str(output / "compose.yml"),
                   "NOVA_ENV_COMPOSE_ENV": str(output / "compose.env"),
                   "NOVAROCKS_SPARK_DEFAULTS": str(defaults),
                   "NOVAROCKS_SPARK_HMS_DEFAULTS": str(hms_defaults),
                   "NOVAROCKS_ICEBERG_HMS_WAREHOUSE": WAREHOUSE}
            response = {"prepared": "iru7_owned"}
            returned = subprocess.CompletedProcess([], 0, b"IRU7_FACTS=" + json.dumps(response).encode(), b"")
            with patch.dict(os.environ, env, clear=True), patch.object(fixture.subprocess, "run", return_value=returned) as run:
                self.assertEqual(fixture.run_spark("prepare", "iru7_owned", "iru7_owned_new"), response)
            args, options = run.call_args
            self.assertEqual(args[0][:11], [
                "docker", "compose", "--env-file", env["NOVA_ENV_COMPOSE_ENV"],
                "-p", env["NOVA_ENV_COMPOSE_PROJECT"], "-f", env["NOVA_ENV_COMPOSE_FILE"],
                "exec", "-T", "spark",
            ])
            self.assertEqual(args[0][-4:], ["prepare", "iru7_owned", "iru7_owned_new", WAREHOUSE])
            with tarfile.open(fileobj=io.BytesIO(options["input"])) as archive:
                program = archive.extractfile("fixture.py").read().decode()
                self.assertEqual(program, fixture.SPARK_PROGRAM)
                settings = archive.extractfile("spark-defaults.conf").read().decode()
                self.assertIn(defaults.read_text(), settings)
                self.assertIn(hms_defaults.read_text(), settings)

    def test_inventory_walks_every_page_and_both_name_locations(self):
        xml_ns = "http://s3.amazonaws.com/doc/2006-03-01/"
        prefixes = set()

        def page(bucket, query):
            self.assertEqual(bucket, "warehouse")
            self.assertEqual(query["max-keys"], "2")
            second = "continuation-token" in query
            prefix = query["prefix"]
            prefixes.add(prefix)
            root = ET.Element(f"{{{xml_ns}}}ListBucketResult")
            ET.SubElement(root, f"{{{xml_ns}}}IsTruncated").text = str(not second).lower()
            if not second:
                ET.SubElement(root, f"{{{xml_ns}}}NextContinuationToken").text = "next"
            row = ET.SubElement(root, f"{{{xml_ns}}}Contents")
            for tag, value in {"Key": prefix + ("second" if second else "first"), "ETag": "etag", "Size": "4"}.items():
                ET.SubElement(row, f"{{{xml_ns}}}{tag}").text = value
            return root

        with patch.dict(os.environ, {"NOVAROCKS_ICEBERG_HMS_WAREHOUSE": WAREHOUSE}, clear=True), patch.object(fixture, "s3_request", side_effect=page):
            objects, pages = fixture.inventory("iru7_owned", new_namespace="iru7_owned_new")
        self.assertEqual(len(prefixes), 5)
        self.assertTrue(any(prefix.endswith("/iru7_owned_new.db/") for prefix in prefixes))
        self.assertEqual(pages, 10)
        self.assertEqual(len(objects), 10)
        self.assertTrue(all(entry == {"etag": "etag", "size": 4} for entry in objects.values()))


if __name__ == "__main__":
    unittest.main()
