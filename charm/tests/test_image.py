"""Optional Docker test of the actual Pebble command, auth and PostgreSQL recovery."""

import base64
import hashlib
import io
import json
import os
import secrets
import subprocess
import tarfile
import time
from http.client import HTTPConnection

import pytest
import websocket

from charm import database_file, relay_layer

IMAGE = os.environ.get("TETHER_TEST_IMAGE")
pytestmark = pytest.mark.skipif(
    not IMAGE, reason="set TETHER_TEST_IMAGE to a local relay image"
)


def docker(*args, stdin=None):
    return (
        subprocess.run(
            ["docker", *args],
            input=stdin,
            check=True,
            stdout=subprocess.PIPE,
        )
        .stdout.decode()
        .strip()
    )


def eventually(test):
    for _ in range(60):
        try:
            if test():
                return
        except OSError:
            pass
        time.sleep(0.5)
    pytest.fail("timed out waiting for the test workload")


def copy_file(container, path, data, uid):
    buf = io.BytesIO()
    directory, name = path.rsplit("/", 1)
    with tarfile.open(fileobj=buf, mode="w") as archive:
        info = tarfile.TarInfo(name)
        info.mode = 0o400
        info.uid = info.gid = uid
        info.size = len(data)
        archive.addfile(info, io.BytesIO(data))
    docker("cp", "-a", "-", f"{container}:{directory}", stdin=buf.getvalue())


def test_restore_after_restart(tmp_path):
    network = "tether-smoke-" + secrets.token_hex(6)
    password = secrets.token_hex(12) + ":?#@/"
    token = secrets.token_hex(32)
    digest = hashlib.sha256(token.encode()).hexdigest()
    service = relay_layer(digest, 8).services["relay"]
    key, cert = tmp_path / "key", tmp_path / "cert"
    ca, signing_key, csr = tmp_path / "ca", tmp_path / "signing-key", tmp_path / "csr"

    def openssl(*args):
        subprocess.run(["openssl", *args], check=True, stderr=subprocess.PIPE)

    openssl(
        "req",
        "-x509",
        "-nodes",
        "-newkey",
        "rsa:2048",
        "-subj",
        "/CN=Test CA",
        "-keyout",
        signing_key,
        "-out",
        ca,
        "-days",
        "1",
    )
    openssl(
        "req",
        "-new",
        "-nodes",
        "-newkey",
        "rsa:2048",
        "-subj",
        "/CN=primary",
        "-addext",
        "subjectAltName=DNS:primary",
        "-keyout",
        key,
        "-out",
        csr,
    )
    openssl(
        "x509",
        "-req",
        "-in",
        csr,
        "-CA",
        ca,
        "-CAkey",
        signing_key,
        "-copy_extensions",
        "copy",
        "-out",
        cert,
        "-days",
        "1",
    )
    docker("network", "create", network)
    containers = []
    try:
        db = docker(
            "create",
            "--network",
            network,
            "--network-alias",
            "primary",
            "-e",
            "POSTGRES_USER=tether",
            "-e",
            f"POSTGRES_PASSWORD={password}",
            "postgres:16-alpine",
            "-c",
            "ssl=on",
            "-c",
            "ssl_cert_file=/tmp/server.crt",
            "-c",
            "ssl_key_file=/tmp/server.key",
        )
        containers.append(db)
        # UID 70 is the postgres account in the Alpine image.
        copy_file(db, "/tmp/server.crt", cert.read_bytes(), 70)
        copy_file(db, "/tmp/server.key", key.read_bytes(), 70)
        docker("start", db)
        eventually(
            lambda: (
                docker(
                    "exec",
                    db,
                    "sh",
                    "-c",
                    "pg_isready -q -U tether -h localhost && echo ready || true",
                )
                == "ready"
            )
        )
        credentials = database_file(
            {
                "username": "tether",
                "password": password,
                "endpoints": "primary:5432",
                "tls": "true",
                "tls-ca": ca.read_text(),
            },
            "tether",
        )
        env = [
            v
            for k, value in service.environment.items()
            for v in ("-e", f"{k}={value}")
        ]
        relay = docker(
            "create",
            "--network",
            network,
            "-p",
            "127.0.0.1::6420",
            "--user",
            "1001:1001",
            *env,
            "-e",
            "ERL_FLAGS=+S 2:2",
            IMAGE,
            *service.command.split(),
        )
        containers.append(relay)
        copy_file(
            relay,
            service.environment["TETHER_DATABASE_FILE"],
            credentials.encode(),
            1001,
        )
        docker("start", relay)

        def port():
            return int(docker("port", relay, "6420/tcp").rsplit(":", 1)[1])

        def request(path, headers=None):
            conn = HTTPConnection("127.0.0.1", port(), timeout=6)
            try:
                if path == "/actors":
                    body = json.dumps({"name": "room", "key": json.dumps(["demo"])})
                    conn.request("PUT", path, body, headers or {})
                else:
                    conn.request("GET", path)
                response = conn.getresponse()
                return response.status, response.read()
            finally:
                conn.close()

        eventually(lambda: request("/ready")[0] == 200)
        assert request("/actors")[0] == 401
        auth = {"Authorization": "Bearer " + token}
        status, body = request("/actors", auth)
        assert status == 200
        actor = json.loads(body)["actor"]["actor_id"]

        def join():
            sock = websocket.create_connection(
                f"ws://127.0.0.1:{port()}/gateway/{actor}/websocket/",
                header=auth,
                suppress_origin=True,
                timeout=5,
                http_no_proxy=["127.0.0.1"],
            )
            assert "joined" in sock.recv()
            snapshot = sock.recv()
            assert snapshot.startswith(b"%LOR")
            return sock, snapshot[4:]

        def evaluate(code):
            return docker("exec", relay, "/app/bin/tether_relay", "eval", code)

        update = evaluate(
            'd=Loro.new(); Loro.text_insert(d,"body",0,"round-trip"); IO.puts(Base.encode64(Loro.export_updates(d)))'
        )
        sock, _ = join()
        docker("stop", "-t", "5", db)
        eventually(lambda: request("/ready")[0] == 503)
        assert request("/health")[0] == 200
        sock.send_binary(b"%LOR" + base64.b64decode(update))
        time.sleep(3)
        docker("start", db)
        eventually(lambda: request("/ready")[0] == 200)
        eventually(
            lambda: (
                docker(
                    "exec",
                    db,
                    "psql",
                    "-U",
                    "tether",
                    "-Atc",
                    "SELECT count(*) FROM rooms",
                )
                == "1"
            )
        )
        sock.close()
        docker("restart", relay)
        eventually(lambda: request("/ready")[0] == 200)
        sock, snapshot = join()
        sock.close()
        encoded = base64.b64encode(snapshot).decode()
        assert (
            evaluate(
                f'd=Loro.new(); Loro.import(d, Base.decode64!("{encoded}")); IO.puts(Loro.text_value(d,"body"))'
            )
            == "round-trip"
        )
    finally:
        for name in reversed(containers):
            docker("rm", "-fv", name)
        docker("network", "rm", network)
