import importlib
import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

sys.path.append(str(Path(__file__).resolve().parents[2]))


class TestDataverseDiagnostics(TestCase):
    def setUp(self):
        env = patch.dict("os.environ", {
            "BASE_DIR": str(Path(__file__).resolve().parents[2]),
            "DB_URL": "acp:secret@localhost:5432",
        })
        env.start()
        self.addCleanup(env.stop)
        self.module = importlib.import_module("src.acp.plugins.dataverse_api_depositor")
        settings = patch.object(self.module, "app_settings", Mock())
        settings.start().get.return_value = 1200
        self.addCleanup(settings.stop)
        self.db = Mock()
        self.db.find_dataset_by_id.return_value = SimpleNamespace(
            metadata_type=self.module.MetadataType.JSON
        )
        self.plugin = self.module.DataverseIngester(
            dataset_id="dataset-1",
            app_name="test",
            target=SimpleNamespace(
                repo_name="dataverse",
                base_url="https://dataverse.example",
                target_url="https://dataverse.example/api/dataverses/root/datasets",
                metadata=SimpleNamespace(transformed_metadata=True),
                initial_release_version=self.module.StateVersion.DRAFT,
            ),
            db_manager=self.db,
        )
        self.db.reset_mock()
        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        path = Path(self.temp_dir.name) / "video.mp4"
        path.write_bytes(b"x" * 100_000)
        self.file = SimpleNamespace(name=path.name, path=str(path))

    def test_upload_progress_is_rate_limited_and_reports_response(self):
        response = Mock(status_code=200)
        headers = {"X-Dataverse-key": "test-key"}

        def post(url, *, data, headers, timeout):
            self.assertIn("multipart/form-data; boundary=", headers["Content-Type"])
            self.assertEqual(headers["X-Dataverse-key"], "test-key")
            self.assertEqual(timeout, 1200)
            body = bytearray()
            while chunk := data.read(1024):
                body.extend(chunk)
            for _ in range(5):
                data.read(1024)
            self.assertIn(b"Content-Type: video/mp4", body)
            return response

        with (
            patch.object(self.module.requests, "post", side_effect=post),
            self.assertLogs(level="INFO") as logs,
        ):
            result = self.plugin._DataverseIngester__post_file(
                "https://dataverse.example/add", self.file, "video/mp4", {}, headers
            )

        self.assertIs(result, response)
        progress = [line for line in logs.output if "Dataverse upload progress:" in line]
        self.assertEqual(len(progress), 20)
        self.assertIn("progress=100.0%", progress[-1])
        self.assertEqual(sum("awaiting response" in line for line in logs.output), 1)
        self.assertIn("status=200", logs.output[-1])
        self.assertNotIn("test-key", "\n".join(logs.output))
        self.assertEqual(headers, {"X-Dataverse-key": "test-key"})

    def test_slow_stream_reports_progress_before_five_percent(self):
        clock = [0.0]

        def post(url, *, data, **kwargs):
            clock[0] = 31.0
            data.read(1)
            clock[0] = 32.0
            data.read(1)
            return Mock(status_code=200)

        with (
            patch.object(self.module.time, "perf_counter", side_effect=lambda: clock[0]),
            patch.object(self.module.requests, "post", side_effect=post),
            self.assertLogs(level="INFO") as logs,
        ):
            self.plugin._DataverseIngester__post_file(
                "https://dataverse.example/add", self.file, "video/mp4", {}, {}
            )

        progress = [line for line in logs.output if "Dataverse upload progress:" in line]
        self.assertEqual(len(progress), 1)
        self.assertIn("bytes_read=1/", progress[0])
        self.assertIn("elapsed=31.00s", progress[0])
        self.assertFalse(any("awaiting response" in line for line in logs.output))

    def test_upload_timeout_logs_last_byte_count_and_propagates(self):
        error = self.module.requests.Timeout("Timed out")

        def post(url, *, data, **kwargs):
            data.read(1024)
            raise error

        with (
            patch.object(self.module.requests, "post", side_effect=post),
            self.assertLogs(level="INFO") as logs,
            self.assertRaises(self.module.requests.Timeout) as raised,
        ):
            self.plugin._DataverseIngester__post_file(
                "https://dataverse.example/add", self.file, "video/mp4", {}, {}
            )

        self.assertIs(raised.exception, error)
        self.assertTrue(any(
            "request failed: dataset_id=dataset-1 file=video.mp4 bytes_read=1024/" in line
            for line in logs.output
        ))
        self.assertFalse(any("Dataverse upload response:" in line for line in logs.output))

    def test_pid_checkpoint_precedes_uploads_even_when_upload_fails(self):
        for fail_upload in (False, True):
            with self.subTest(fail_upload=fail_upload):
                self.db.reset_mock()
                response_body = {"data": {"persistentId": "doi:10.1234/TEST"}}
                response = Mock(status_code=201)
                response.json.return_value = response_body
                target_response = self.module.TargetResponse(url=self.plugin.target.target_url)
                result = self.module.TargetDataModel(response=target_response)

                def ingest(*args):
                    self.db.update_target_repo_deposit_status.assert_called_once()
                    checkpoint = self.db.update_target_repo_deposit_status.call_args.args[0]
                    self.assertEqual(checkpoint.deposit_status, self.module.DepositStatus.PROGRESS)
                    self.assertEqual(
                        checkpoint.external_identifiers[0]["value"], "doi:10.1234/TEST"
                    )
                    saved = json.loads(checkpoint.target_service_response)
                    self.assertEqual(saved["response"]["status_code"], 201)
                    self.assertEqual(saved["response"]["content"], response_body)
                    if fail_upload:
                        raise self.module.requests.Timeout("Upload stalled")

                with (
                    patch.object(self.module.requests, "post", return_value=response),
                    patch.object(
                        self.module.DataverseIngester,
                        "_DataverseIngester__ingest_files",
                        side_effect=ingest,
                    ),
                ):
                    if fail_upload:
                        with self.assertRaises(self.module.requests.Timeout):
                            self.plugin._DataverseIngester__process_submit_dataset(
                                {}, "{}", "{}", target_response, result
                            )
                    else:
                        self.plugin._DataverseIngester__process_submit_dataset(
                            {}, "{}", "{}", target_response, result
                        )
                        self.assertEqual(result.deposit_status, self.module.DepositStatus.FINISH)
