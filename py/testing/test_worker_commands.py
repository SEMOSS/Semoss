import json
import os
import socket
import struct
import subprocess
import sys
import tempfile
import time
import unittest

PY_FOLDER = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class TestWorkerCommands(unittest.TestCase):
    """The commands the server sends to a Python worker, against a real worker."""

    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        insight_folder = os.path.join(self.folder.name, "insight")
        os.mkdir(insight_folder)
        with socket.socket() as free:
            free.bind(("127.0.0.1", 0))
            port = free.getsockname()[1]
        self.log = open(os.path.join(self.folder.name, "worker.log"), "w")
        self.addCleanup(self.log.close)
        self.worker = subprocess.Popen(
            [
                sys.executable,
                os.path.join(PY_FOLDER, "gaas_tcp_socket_server.py"),
                "--port",
                str(port),
                "--max_count",
                "1",
                "--py_folder",
                PY_FOLDER,
                "--insight_folder",
                insight_folder,
                "--prefix",
                "p_1",
                "--timeout",
                "-1",
                "--start",
                "True",
            ],
            stdout=self.log,
            stderr=self.log,
        )
        self.addCleanup(self.stop_worker)
        self.connection = self.connect(port)
        self.addCleanup(self.connection.close)
        self.sent = 0

    def stop_worker(self):
        if self.worker.poll() is None:
            self.worker.kill()
        self.worker.wait()

    def connect(self, port):
        for _ in range(150):
            try:
                connection = socket.create_connection(("127.0.0.1", port), 1)
                connection.settimeout(30)
                return connection
            except OSError:
                time.sleep(0.2)
        self.fail("the worker did not start")

    def send(self, operation, payload, **more):
        self.sent += 1
        epoc = f"e{self.sent}".ljust(20)
        message = {
            "epoc": epoc,
            "operation": operation,
            "payload": payload,
            "response": False,
            "insightId": "i1",
            **more,
        }
        body = json.dumps(message).encode("utf-8")
        self.connection.sendall(struct.pack(">I", len(body)) + epoc.encode() + body)

    def receive(self, size):
        data = b""
        while len(data) < size:
            part = self.connection.recv(size - len(data))
            if not part:
                self.fail("the worker closed the connection")
            data += part
        return data

    def answer(self):
        while True:
            size = struct.unpack(">I", self.receive(4))[0]
            message = json.loads(self.receive(size))
            if message.get("response") and not message.get("interim"):
                return message

    def test_the_prefix_is_set(self):
        self.send("CMD", ["prefix", "p_2"])

        answer = self.answer()

        self.assertFalse(answer.get("ex"))
        self.assertIn("prefix set", str(answer["payload"]))

    def test_a_shell_command_is_an_error_and_python_still_runs(self):
        made = os.path.join(self.folder.name, "made.txt")
        for method in ("constructor", "executeCommand"):
            self.send(
                "CMD",
                [f"touch {made}"],
                methodName=method,
                insightId=f"m__{self.folder.name}",
            )
            self.assertTrue(self.answer().get("ex"), method)

        self.assertFalse(os.path.exists(made))
        self.send("PYTHON", ["1 + 1"])
        answer = self.answer()
        self.assertFalse(answer.get("ex"))
        self.assertEqual("2", str(answer["payload"][0]))

    def test_a_logout_ends_the_worker(self):
        self.send("CMD", ["CLOSE_ALL_LOGOUT<o>"], methodName="CLOSE_ALL_LOGOUT<o>")

        self.worker.wait(20)


if __name__ == "__main__":
    unittest.main()
