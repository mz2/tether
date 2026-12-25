"""Reconcile against the database protocol used by postgresql-k8s 16."""

import json
from dataclasses import replace

import ops
import pytest
from ops import pebble, testing

from charm import DATABASE_FILE, TetherCharm

CONFIG = {"token-sha256": "a" * 64}
DB = {
    "endpoints": "primary.svc:5432,other:5432",
    "username": "relay",
    "password": "a:b/?%#@",
}


@pytest.fixture
def ctx():
    return testing.Context(TetherCharm, app_name="tether-test")


@pytest.fixture
def state(tmp_path):
    container = testing.Container(
        "relay",
        can_connect=True,
        mounts={"data": testing.Mount(location="/app/data", source=tmp_path)},
    )
    relation = testing.Relation("database", remote_app_data=DB)
    return testing.State(
        leader=True, config=CONFIG, containers={container}, relations={relation}
    )


def test_requests_database(ctx, state):
    rel = testing.Relation("database")
    out = ctx.run(ctx.on.relation_created(rel), replace(state, relations={rel}))
    request = out.get_relation(rel.id).local_app_data
    assert request["database"] == "tether_test"
    assert "password" in json.loads(request["requested-secrets"])


def test_configure_and_repeat(ctx, state, tmp_path):
    out = ctx.run(ctx.on.pebble_ready(state.get_container("relay")), state)
    assert out.unit_status == ops.ActiveStatus()
    assert testing.TCPPort(6420) in out.opened_ports
    plan = out.get_container("relay").plan
    assert DB["password"] not in plan.to_yaml()
    assert DB["password"] not in str(ctx.juju_log)
    service = plan.services["relay"]
    assert service.environment["TETHER_DATABASE_FILE"] == DATABASE_FILE
    assert service.environment["TETHER_TOKEN_SHA256"] == CONFIG["token-sha256"]
    assert plan.checks["ready"].http["url"].endswith("/ready")
    path = tmp_path / "postgres.json"
    assert json.loads(path.read_text()) == {
        "database": "tether_test",
        "username": "relay",
        "password": DB["password"],
        "host": "primary.svc",
        "port": 5432,
        "tls": False,
        "ca": None,
    }
    written = path.stat().st_mtime_ns
    again = ctx.run(ctx.on.update_status(), out)
    assert again.unit_status == ops.ActiveStatus()
    assert path.stat().st_mtime_ns == written


@pytest.mark.parametrize(
    "changes",
    [
        {"relations": set()},
        {"config": {}},
        {"config": {"token-sha256": "invalid"}},
        {"planned_units": 2},
        {"leader": False},
        {"config": {**CONFIG, "max-connections": 0}},
        {"config": {**CONFIG, "require-database-tls": True}},
    ],
)
def test_fail_closed(ctx, state, tmp_path, changes):
    running = ctx.run(ctx.on.config_changed(), state)
    out = ctx.run(ctx.on.config_changed(), replace(running, **changes))
    assert isinstance(out.unit_status, ops.BlockedStatus)
    assert not (tmp_path / "postgres.json").exists()
    assert (
        out.get_container("relay").service_statuses["relay"]
        == pebble.ServiceStatus.INACTIVE
    )


def test_relation_loss(ctx, state, tmp_path):
    running = ctx.run(ctx.on.config_changed(), state)
    out = ctx.run(ctx.on.relation_broken(next(iter(running.relations))), running)
    assert isinstance(out.unit_status, ops.BlockedStatus)
    assert not (tmp_path / "postgres.json").exists()


def test_secret_rotation_and_tls(ctx, state, tmp_path):
    secret = testing.Secret(tracked_content={"password": "old", "username": "relay"})
    tls = testing.Secret(tracked_content={"tls": "True", "tls-ca": "test CA"})
    rel = testing.Relation(
        "database",
        remote_app_data={
            "secret-user": secret.id,
            "secret-tls": tls.id,
            "endpoints": "[::1]:5433",
        },
    )
    state = replace(
        state,
        relations={rel},
        secrets={secret, tls},
        config={**CONFIG, "require-database-tls": True},
    )
    out = ctx.run(ctx.on.relation_changed(rel), state)
    assert out.unit_status == ops.ActiveStatus()
    path = tmp_path / "postgres.json"
    config = json.loads(path.read_text())
    assert config["password"] == "old"
    assert config["tls"] and config["ca"] == "test CA"
    assert (config["host"], config["port"]) == ("::1", 5433)
    updated = replace(
        out.get_secret(id=secret.id),
        latest_content={"password": "new", "username": "relay"},
    )
    ctx.run(
        ctx.on.secret_changed(updated),
        replace(out, secrets={updated, out.get_secret(id=tls.id)}),
    )
    assert json.loads(path.read_text())["password"] == "new"


def test_incomplete_endpoint(ctx, state):
    rel = testing.Relation(
        "database", remote_app_data={**DB, "endpoints": "incomplete"}
    )
    out = ctx.run(ctx.on.config_changed(), replace(state, relations={rel}))
    assert isinstance(out.unit_status, ops.WaitingStatus)
    assert not out.get_container("relay").plan.services


def test_recovery_after_missing_config(ctx, state, tmp_path):
    running = ctx.run(ctx.on.config_changed(), state)
    stopped = ctx.run(ctx.on.config_changed(), replace(running, config={}))
    resumed = ctx.run(ctx.on.config_changed(), replace(stopped, config=CONFIG))
    assert resumed.unit_status == ops.ActiveStatus()
    assert (tmp_path / "postgres.json").is_file()
    assert (
        resumed.get_container("relay").service_statuses["relay"]
        == pebble.ServiceStatus.ACTIVE
    )


def test_endpoint_change(ctx, state, tmp_path):
    started = ctx.run(ctx.on.config_changed(), state)
    changed = replace(
        next(iter(started.relations)),
        remote_app_data={**DB, "endpoints": "replacement:5432"},
    )
    out = ctx.run(
        ctx.on.relation_changed(changed), replace(started, relations={changed})
    )
    assert out.unit_status == ops.ActiveStatus()
    assert json.loads((tmp_path / "postgres.json").read_text())["host"] == "replacement"


def test_pebble_unavailable(ctx, state):
    state = replace(state, containers={testing.Container("relay")})
    assert isinstance(
        ctx.run(ctx.on.config_changed(), state).unit_status, ops.WaitingStatus
    )


def test_unavailable_tls_secret(ctx, state, tmp_path):
    rel = testing.Relation(
        "database", remote_app_data={**DB, "secret-tls": "secret:missing"}
    )
    out = ctx.run(ctx.on.config_changed(), replace(state, relations={rel}))
    assert isinstance(out.unit_status, ops.WaitingStatus)
    assert not (tmp_path / "postgres.json").exists()
