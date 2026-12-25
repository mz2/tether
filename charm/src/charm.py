#!/usr/bin/env python3
"""Operate one authenticated Tether relay with a related PostgreSQL database."""

import json
import re
from urllib.parse import urlsplit

import ops
from charms.data_platform_libs.v0.data_interfaces import DatabaseRequires
from ops import pebble

PORT = 6420
DATABASE_FILE = "/app/data/postgres.json"
SERVICE = "relay"


def database_file(data: dict[str, str], name: str) -> str:
    """Encode the primary endpoint and relation secrets without URL interpolation."""
    endpoint = data["endpoints"].split(",")[0].strip()
    address = urlsplit("//" + endpoint)
    if (
        not address.hostname
        or address.username is not None
        or address.path
        or address.query
        or address.fragment
    ):
        raise ValueError("Invalid database endpoint")
    if not address.port or not data["username"] or not data["password"]:
        raise ValueError("Incomplete database credentials")
    if data.get("secret-tls") and not data.get("tls"):
        raise ValueError("Incomplete database TLS secret")
    tls = data.get("tls", "false").lower()
    if tls not in ("true", "false"):
        raise ValueError("Invalid database TLS flag")
    return json.dumps(
        {
            "host": address.hostname,
            "port": address.port,
            "database": data.get("database") or name,
            "username": data["username"],
            "password": data["password"],
            "tls": tls == "true",
            "ca": data.get("tls-ca") or None,
        },
        sort_keys=True,
    )


def relay_layer(digest: str, limit: int) -> pebble.Layer:
    """Build the public part of the Pebble plan. No database secrets belong here."""
    return pebble.Layer(
        {
            "summary": "Tether document relay",
            "services": {
                SERVICE: {
                    "override": "replace",
                    "startup": "enabled",
                    "command": "/app/bin/tether_relay start",
                    "working-dir": "/app",
                    "user-id": 1001,
                    "group-id": 1001,
                    "environment": {
                        "PORT": str(PORT),
                        "BIND_IP": "0.0.0.0",
                        "RELEASE_DISTRIBUTION": "none",
                        "TETHER_DATABASE_FILE": DATABASE_FILE,
                        "TETHER_TOKEN_SHA256": digest,
                        "ROOM_MAX_CONNECTIONS": str(limit),
                    },
                }
            },
            "checks": {
                level: {
                    "override": "replace",
                    "level": level,
                    "period": "10s",
                    "timeout": "4s",
                    "threshold": 3,
                    "http": {"url": f"http://127.0.0.1:{PORT}/{path}"},
                }
                for level, path in (("alive", "health"), ("ready", "ready"))
            },
        }
    )


class TetherCharm(ops.CharmBase):
    """Keep the relay stopped unless both persistence and authentication are available."""

    def __init__(self, framework: ops.Framework):
        super().__init__(framework)
        self.container = self.unit.get_container(SERVICE)
        self.db_name = self.app.name.replace("-", "_")
        self.db = DatabaseRequires(
            self, relation_name="database", database_name=self.db_name
        )
        for event in (
            self.on.relay_pebble_ready,
            self.on.relay_pebble_check_failed,
            self.on.relay_pebble_check_recovered,
            self.on.config_changed,
            self.on.start,
            self.on.upgrade_charm,
            self.on.update_status,
            self.on.leader_elected,
            self.on.replicas_relation_joined,
            self.on.replicas_relation_departed,
            self.on.database_relation_created,
            self.on.database_relation_changed,
            self.on.database_relation_broken,
            self.on.secret_changed,
        ):
            framework.observe(event, self._reconcile)

    def _reconcile(self, event: ops.EventBase) -> None:
        self.unit.set_ports(PORT)
        if not self.container.can_connect():
            self.unit.status = ops.WaitingStatus("Waiting for Pebble")
            return
        try:
            self.unit.status = self._configure(event)
        except (pebble.Error, ops.ModelError):
            # Pebble change errors can include process output.
            self.unit.status = ops.WaitingStatus(
                "Could not configure relay. Check workload logs"
            )

    def _stop(self, status: ops.StatusBase) -> ops.StatusBase:
        # A deliberately stopped relay should not trigger a liveness restart loop.
        checks = self.container.get_checks()
        if "alive" in checks:
            self.container.stop_checks("alive")
        if SERVICE in self.container.get_services():
            self.container.stop(SERVICE)
        self.container.remove_path(DATABASE_FILE, recursive=True)
        return status

    def _configure(self, event: ops.EventBase) -> ops.StatusBase:
        # A room has one in-memory owner. PostgreSQL does not coordinate writers.
        peers = self.model.get_relation("replicas")
        if (
            self.app.planned_units() != 1
            or (peers and peers.units)
            or not self.unit.is_leader()
        ):
            return self._stop(ops.BlockedStatus("Scale Tether to exactly one unit"))

        digest = (self.config.get("token-sha256") or "").strip().lower()
        if not re.fullmatch("[0-9a-f]{64}", digest):
            return self._stop(
                ops.BlockedStatus("Set token-sha256 to the application token digest")
            )
        limit = self.config["max-connections"]
        if limit < 1:
            return self._stop(ops.BlockedStatus("max-connections must be positive"))

        if isinstance(event, ops.RelationBrokenEvent) or not self.model.get_relation(
            "database"
        ):
            return self._stop(
                ops.BlockedStatus("Integrate the database endpoint with PostgreSQL")
            )
        try:
            data = next(iter(self.db.fetch_relation_data().values()))
            credentials = database_file(data, self.db_name)
        except (KeyError, ValueError, StopIteration, ops.ModelError):
            return self._stop(
                ops.WaitingStatus("Waiting for PostgreSQL credentials and endpoint")
            )
        if (
            self.config["require-database-tls"]
            and data.get("tls", "").lower() != "true"
        ):
            return self._stop(
                ops.BlockedStatus("Enable TLS on the related PostgreSQL cluster")
            )

        container = self.container
        previous = None
        if container.exists(DATABASE_FILE):
            with container.pull(DATABASE_FILE) as file:
                previous = file.read()
        if previous != credentials:
            # Stop before replacing the file. A later hook can safely retry if interrupted.
            if SERVICE in container.get_services():
                container.stop(SERVICE)
            if previous is not None:
                container.remove_path(DATABASE_FILE)
            container.push(
                DATABASE_FILE,
                credentials,
                permissions=0o400,
                user_id=1001,
                group_id=1001,
            )

        container.add_layer(SERVICE, relay_layer(digest, limit), combine=True)
        container.replan()
        container.start_checks("alive")
        if not container.get_service(SERVICE).is_running():
            return ops.WaitingStatus("Waiting for the relay process")
        ready = container.get_checks().get("ready")
        if not ready or ready.status != pebble.CheckStatus.UP:
            return ops.WaitingStatus("Waiting for relay and PostgreSQL readiness")
        return ops.ActiveStatus()


if __name__ == "__main__":
    ops.main(TetherCharm)
