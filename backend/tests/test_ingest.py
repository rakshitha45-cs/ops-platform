import os, uuid
os.environ["DATABASE_URL"] = "sqlite:///./test.db"
import pytest
from fastapi.testclient import TestClient
from app.main import app
from app.db import engine, Base, SessionLocal
from app.models import Event, Device


@pytest.fixture(autouse=True)
def client():
    Base.metadata.drop_all(engine)
    with TestClient(app) as c:
        yield c


def ev(**kw):
    base = {"event_id": str(uuid.uuid4()), "device_id": "dev-1",
            "ts": "2026-12-18T10:00:00Z", "type": "temperature", "payload": {"value": 25}}
    base.update(kw)
    return base


def test_valid_event_accepted(client):
    r = client.post("/events", json=ev())
    assert r.status_code == 202 and r.json()["accepted"] == 1
    assert client.get("/devices").json()[0]["id"] == "dev-1"


def test_duplicate_stored_once(client):
    e = ev()
    client.post("/events", json=e)
    r = client.post("/events", json=[e, e])
    assert r.json()["duplicates"] == 2
    with SessionLocal() as db:
        assert db.query(Event).count() == 1


def test_malformed_rejected_but_rest_of_batch_kept(client):
    r = client.post("/events", json=[ev(), {"device_id": "x"}, ev(ts="not-a-date")])
    j = r.json()
    assert j["accepted"] == 1 and len(j["rejected"]) == 2


def test_out_of_order_does_not_move_last_event_ts_back(client):
    client.post("/events", json=ev(ts="2026-12-18T10:05:00Z"))
    client.post("/events", json=ev(ts="2026-12-18T10:01:00Z"))
    with SessionLocal() as db:
        assert db.get(Device, "dev-1").last_event_ts.minute == 5


def test_invalid_json(client):
    r = client.post("/events", content="{oops", headers={"content-type": "application/json"})
    assert r.status_code == 400


def test_health(client):
    assert client.get("/health").json()["status"] == "ok"
