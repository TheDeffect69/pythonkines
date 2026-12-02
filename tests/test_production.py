import os
import stat
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import production_entrypoint


class ProductionEntrypointTests(unittest.TestCase):
    def test_credentials_are_persistent_and_private(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first, path = production_entrypoint.credentials(root)
            second, repeated_path = production_entrypoint.credentials(root)
            self.assertEqual(first, second)
            self.assertEqual(path, repeated_path)
            self.assertEqual(set(first), {"admin", "operator", "viewer"})
            if os.name != "nt":
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)

    def test_command_starts_only_the_tls_coordinator(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cert, key = root / "server.crt", root / "server.key"
            cert.write_text("test certificate", encoding="ascii")
            key.write_text("test key", encoding="ascii")
            environment = {
                "LAB_DATA_DIR": directory,
                "LAB_BIND_HOST": "0.0.0.0",
                "LAB_PORT": "8443",
                "LAB_TLS_CERT": str(cert),
                "LAB_TLS_KEY": str(key),
            }
            command = production_entrypoint.coordinator_command(environment)
            self.assertIn("coordinator.py", command[2])
            self.assertIn("--cert", command)
            self.assertIn("--key", command)
            self.assertNotIn("demo.py", command)
            self.assertNotIn("mock_service.py", command)
            self.assertEqual(environment["LAB_WORKER_TOKENS"], "{}")
            self.assertTrue(environment["LAB_ADMIN_TOKEN"])

    def test_generates_certificate_for_public_ip(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            def openssl(arguments, **_):
                Path(arguments[arguments.index("-keyout") + 1]).write_text("key", encoding="ascii")
                Path(arguments[arguments.index("-out") + 1]).write_text("cert", encoding="ascii")
            with patch("production_entrypoint.subprocess.run", side_effect=openssl) as run:
                cert, key = production_entrypoint.tls_files({"LAB_PUBLIC_HOST":"192.0.2.10"}, root)
            self.assertTrue(cert.is_file())
            self.assertTrue(key.is_file())
            self.assertIn("IP:192.0.2.10", " ".join(run.call_args.args[0]))


if __name__ == "__main__":
    unittest.main()
