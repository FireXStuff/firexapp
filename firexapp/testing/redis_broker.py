"""A disposable, loopback-only Redis broker for integration tests."""

import shutil
import socket
import subprocess
import time
from contextlib import contextmanager

import redis

_BROKER_START_TIMEOUT = 5
_CLEANUP_TIMEOUT = 5


@contextmanager
def private_redis_broker(logs_dir):
    redis_server = shutil.which("redis-server")
    if redis_server is None:
        raise RuntimeError("This regression requires redis-server on PATH")
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]

    with (logs_dir / "redis.log").open("w") as log:
        server = subprocess.Popen(
            [
                redis_server,
                "--bind",
                "127.0.0.1",
                "--port",
                str(port),
                "--protected-mode",
                "yes",
                "--save",
                "",
                "--appendonly",
                "no",
                "--dir",
                str(logs_dir),
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        client = redis.Redis(
            host="127.0.0.1", port=port, socket_connect_timeout=0.2, socket_timeout=0.2
        )
        try:
            deadline = time.monotonic() + _BROKER_START_TIMEOUT
            while time.monotonic() < deadline:
                if server.poll() is not None:
                    raise RuntimeError((logs_dir / "redis.log").read_text())
                try:
                    if client.ping():
                        break
                except (
                    redis.exceptions.ConnectionError,
                    redis.exceptions.TimeoutError,
                ):
                    time.sleep(0.02)
            else:
                raise TimeoutError("Private Redis broker did not become ready")

            # Do not send a control command if another server won the port race.
            if client.info("server")["process_id"] != server.pid:
                raise RuntimeError("The Redis server is not this test's private broker")
            yield f"redis://127.0.0.1:{port}/0"
        finally:
            client.close()
            if server.poll() is None:
                server.terminate()
                try:
                    server.wait(timeout=_CLEANUP_TIMEOUT)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait(timeout=_CLEANUP_TIMEOUT)
