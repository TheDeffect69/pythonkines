import json
import os
import signal
import socket
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import demo
import server_fleet


class ServerFleetTests(unittest.TestCase):
    def test_dynamic_credential_is_bound_to_worker_and_instance(self):
        token = server_fleet.local_token("local-key", "worker-4")
        with patch.dict(os.environ, {"LAB_FLEET_KEY":"local-key", "LAB_FLEET_STATE":"demo"}):
            self.assertEqual(server_fleet.identify_local_worker(token), ("agent", "worker-4"))
            self.assertIsNone(server_fleet.identify_local_worker(token.replace("worker-4", "worker-5")))
            self.assertIsNone(server_fleet.identify_local_worker("lf1..."))
        with patch.dict(os.environ, {"LAB_FLEET_KEY":"other", "LAB_FLEET_STATE":"demo"}):
            self.assertIsNone(server_fleet.identify_local_worker(token))

    @contextmanager
    def start_demo(self, state, api_port, mock_port):
        handlers = {}
        failures = []
        args = ["demo.py", "--state", str(state), "--port", str(api_port), "--mock-port", str(mock_port)]
        def run():
            try:
                demo.main()
            except BaseException as exc:
                failures.append(exc)
        with patch("sys.argv", args), patch("demo.signal.signal", handlers.__setitem__):
            thread = threading.Thread(target=run)
            thread.start()
            try:
                yield
            finally:
                if signal.SIGINT in handlers:
                    handlers[signal.SIGINT](signal.SIGINT, None)
                thread.join(timeout=15)
                self.assertFalse(thread.is_alive())
                self.assertFalse(failures, repr(failures))

    def test_admin_adds_working_node_once_and_restarts_same_fleet(self):
        with socket.socket() as first, socket.socket() as second:
            first.bind(("127.0.0.1", 0))
            second.bind(("127.0.0.1", 0))
            api_port, mock_port = first.getsockname()[1], second.getsockname()[1]
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder)
            tokens = demo.credentials(state)
            def api(path, data=None, role="admin"):
                req = urllib.request.Request(f"http://127.0.0.1:{api_port}/api/{path}",
                    None if data is None else json.dumps(data).encode(), {
                        "Authorization":"Bearer "+tokens[role], "Content-Type":"application/json"})
                opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
                with opener.open(req, timeout=3) as resp:
                    return json.load(resp)
            def wait(test):
                deadline=time.monotonic()+30
                while time.monotonic()<deadline:
                    try:
                        result=test()
                        if result:
                            return result
                    except urllib.error.HTTPError:
                        raise
                    except OSError:
                        pass
                    time.sleep(0.1)
                self.fail("Истекло время ожидания готовности демо-узла")
            payload={"request_id":str(uuid.uuid4()), "threads":2}
            with self.start_demo(state,api_port,mock_port):
                wait(lambda:len(api("workers"))==3)
                for role in ("viewer","operator"):
                    with self.assertRaises(urllib.error.HTTPError) as denied:
                        api("servers",payload,role)
                    self.assertEqual(denied.exception.code,403)
                    denied.exception.close()
                with ThreadPoolExecutor(2) as pool:
                    results=list(pool.map(lambda _:api("servers",payload),range(2)))
                self.assertEqual([r["id"] for r in results], ["worker-4","worker-4"])
                with self.assertRaises(urllib.error.HTTPError) as conflict:
                    api("servers",{**payload,"threads":3})
                self.assertEqual(conflict.exception.code,409)
                conflict.exception.close()
                wait(lambda:api("servers",payload)["status"]=="online")
                self.assertEqual(len(api("workers")),4)
                jid=api("jobs",{"range":"[10,10]","worker_ids":["worker-4"]})["id"]
                api(f"jobs/{jid}/start",{})
                wait(lambda:api(f"jobs/{jid}")["status"]=="completed")
                self.assertEqual(api(f"jobs/{jid}/items")[0]["worker_id"],"worker-4")
            with patch.dict(os.environ,{"LAB_FLEET_STATE":str(state),"LAB_FLEET_SHARED_STORAGE":"0"}):
                self.assertEqual(server_fleet.trusted_storage_root("worker-4"),state.resolve()/"worker-4")
                self.assertIsNone(server_fleet.trusted_storage_root("worker-5"))
                self.assertIsNone(server_fleet.trusted_storage_root("../worker-4"))
            restarted=time.time()
            with self.start_demo(state,api_port,mock_port):
                def all_registered():
                    fleet=api("workers")
                    return len(fleet)==4 and all(w["last_heartbeat"]>=restarted for w in fleet)
                wait(all_registered)
                result=api("servers",payload)
                self.assertEqual((result["id"],result["threads"],result["status"]),("worker-4",2,"online"))
