import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import remote_deploy
from coordinator import Coordinator


class RemoteDeployTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.environment = patch.dict(os.environ, {
            "LAB_KINESCOPE_ONLY":"1",
            "LAB_PUBLIC_URL":"https://coordinator.test:8443",
        })
        self.environment.start()
        self.addCleanup(self.environment.stop)
        tls = self.root / "tls"
        tls.mkdir()
        (tls / "server.crt").write_text("certificate", encoding="ascii")
        self.svc = Coordinator(self.root / "state.sqlite")
        self.addCleanup(self.svc.close)

    @staticmethod
    def request(**changes):
        data = {
            "request_id":"b91d4714-9f2d-4778-84cf-c8b13ccb137a",
            "name":"Worker one", "host":"192.0.2.20", "port":22,
            "user":"ubuntu", "auth_type":"password", "password":"ssh-secret",
            "private_key":"", "sudo_password":"", "threads":8,
        }
        data.update(changes)
        return data

    def test_queue_keeps_only_worker_token_hash_and_is_idempotent(self):
        with patch("remote_deploy.secrets.token_urlsafe", return_value="worker-secret"), \
             patch("remote_deploy.threading.Thread.start") as start:
            with self.svc.transaction() as database:
                first = remote_deploy.queue(self.svc, database, self.request(), "administrator")
            with self.svc.transaction() as database:
                second = remote_deploy.queue(self.svc, database, self.request(), "administrator")
                columns = {row[1] for row in database.execute("PRAGMA table_info(managed_servers)")}
                authenticated = remote_deploy.worker_for_token(database, "worker-secret")
                rejected = remote_deploy.worker_for_token(database, "wrong-secret")
            self.assertEqual(first["id"], second["id"])
            self.assertEqual(authenticated, first["id"])
            self.assertIsNone(rejected)
            self.assertNotIn("password", columns)
            self.assertNotIn("private_key", columns)
            self.assertNotIn("token", first)
            self.assertEqual(start.call_count, 1)

    def test_validation_requires_matching_authentication_material(self):
        with self.assertRaises(remote_deploy.DeployError):
            remote_deploy.validate(self.request(password=""))
        key = "-----BEGIN OPENSSH PRIVATE KEY-----\ntest\n-----END OPENSSH PRIVATE KEY-----"
        values = remote_deploy.validate(self.request(auth_type="key", password="", private_key=key))
        self.assertEqual(values["auth_type"], "key")
        self.assertEqual(values["private_key"], key)

    def test_interrupted_install_can_retry_and_remove_same_server(self):
        with patch("remote_deploy.threading.Thread.start"):
            with self.svc.transaction() as db:
                server = remote_deploy.queue(self.svc,db,self.request(),"administrator")
                remote_deploy.recover_interrupted(db,server["updated_at"]+1)
                self.assertEqual(remote_deploy.get_server(db,server["id"])["status"],"failed")
                retried = remote_deploy.queue(self.svc,db,self.request(
                    request_id="4ea0317e-7766-4b87-87c3-be11e64b8c72"),"administrator",retry_id=server["id"])
                self.assertEqual(retried["id"],server["id"])
                remote_deploy.recover_interrupted(db,retried["updated_at"]+1)
                remote_deploy.record_presence(db,server["id"],retried["updated_at"]+2)
                self.assertEqual(remote_deploy.get_server(db,server["id"])["status"],"online")
                with patch("remote_deploy.token_digest",return_value=db.execute(
                        "SELECT token_hash FROM managed_servers WHERE id=?",(server["id"],)).fetchone()[0]):
                    self.assertEqual(remote_deploy.worker_for_token(db,"test"),server["id"])
                    remote_deploy.retire(db,server["id"])
                    self.assertIsNone(remote_deploy.worker_for_token(db,"test"))
                self.assertEqual(remote_deploy.list_servers(db),[])

    def test_ansible_credentials_exist_only_in_temporary_workspace(self):
        observed = {}
        def completed(arguments, **kwargs):
            inventory_path = Path(arguments[arguments.index("-i") + 1])
            variables_path = Path(arguments[arguments.index("--extra-vars") + 1][1:])
            observed["inventory_path"] = inventory_path
            observed["variables_path"] = variables_path
            observed["inventory"] = json.loads(inventory_path.read_text(encoding="utf-8"))
            observed["variables"] = json.loads(variables_path.read_text(encoding="utf-8"))
            observed["timeout"] = kwargs["timeout"]
            return subprocess.CompletedProcess(arguments, 0, "ok", "")
        server = {
            "id":"remote-test", "host":"192.0.2.20", "port":22, "user":"ubuntu",
            "auth_type":"password", "threads":4,
        }
        credentials = {
            "worker_token":"worker-secret",
            "password":"ssh-secret", "private_key":"", "sudo_password":"",
        }
        with patch("remote_deploy.subprocess.run", side_effect=completed):
            remote_deploy.run_ansible(server, credentials, "https://coordinator.test:8443",
                                      self.root / "tls" / "server.crt")
        host = observed["inventory"]["all"]["hosts"]["target"]
        self.assertEqual(host["ansible_password"], "ssh-secret")
        self.assertEqual(observed["variables"]["worker_token"], "worker-secret")
        self.assertEqual(observed["variables"]["agent_image"], remote_deploy.DEFAULT_AGENT_IMAGE)
        self.assertEqual(observed["timeout"], remote_deploy.DEFAULT_DEPLOY_TIMEOUT)
        self.assertFalse(observed["inventory_path"].exists())
        self.assertFalse(observed["variables_path"].exists())

    def test_agent_image_and_timeout_are_validated(self):
        with patch.dict(os.environ, {
                "LAB_AGENT_IMAGE":"ghcr.io/example/video-agent@sha256:" + "a" * 64,
                "LAB_AGENT_DEPLOY_TIMEOUT":"180"}):
            _, _, image, timeout = remote_deploy._production_inputs(self.svc)
        self.assertEqual(image, "ghcr.io/example/video-agent@sha256:" + "a" * 64)
        self.assertEqual(timeout, 180)

        for environment in (
                {"LAB_AGENT_IMAGE":"https://ghcr.io/example/video-agent:latest"},
                {"LAB_AGENT_DEPLOY_TIMEOUT":"59"},
                {"LAB_AGENT_DEPLOY_TIMEOUT":"not-a-number"}):
            with self.subTest(environment=environment), patch.dict(os.environ, environment):
                with self.assertRaises(remote_deploy.DeployError):
                    remote_deploy._production_inputs(self.svc)

    def test_remote_host_pulls_prebuilt_image_without_build_context(self):
        playbook = (remote_deploy.PROJECT / "ansible" / "deploy_agent.yml").read_text(encoding="utf-8")
        compose = (remote_deploy.PROJECT / "ansible" / "templates" /
                   "docker-compose.agent.yml.j2").read_text(encoding="utf-8")
        self.assertIn("docker compose pull agent", playbook)
        self.assertIn("docker compose up -d --no-build", playbook)
        self.assertNotIn("docker compose up -d --build", playbook)
        self.assertIn('image: "{{ agent_image }}"', compose)
        self.assertNotIn("build:", compose)


if __name__ == "__main__":
    unittest.main()
