import os, uuid
os.environ["DATABASE_URL"] = "sqlite:///./test.db"
from datetime import timedelta
import pytest
from fastapi.testclient import TestClient
from app.main import app
from app.db import engine, Base, SessionLocal
from app.models import Event, Device, Incident, utcnow
from app import worker


@pytest.fixture(autouse=True)
def client():
    Base.metadata.drop_all(engine)
    with TestClient(app) as c:
        yield c


def send(c, **kw):
    e = {"event_id": str(uuid.uuid4()), "device_id": "dev-1", "ts": "2026-12-18T10:00:00Z",
         "type": "temperature", "payload": {"value": 25}}
    e.update(kw); c.post("/events", json=e); return e

def drain():
    with SessionLocal() as db:
        while worker.run_once(db): pass

TEMP_RULE = {"name": "High temp", "type": "threshold", "severity": "critical",
             "config": {"event_type": "temperature", "field": "value", "op": ">", "value": 80}}


def test_threshold_creates_incident_and_below_threshold_does_not(client):
    client.post("/rules", json=TEMP_RULE)
    low = send(client, payload={"value": 50}); send(client, payload={"value": 95}); drain()
    assert len(client.get("/incidents").json()) == 1
    why = client.get(f"/events/{low['event_id']}/evaluations").json()
    assert why[0]["matched"] is False and "does not match" in why[0]["reason"]


def test_repeated_matches_do_not_create_duplicate_incidents(client):
    client.post("/rules", json=TEMP_RULE)
    for _ in range(20): send(client, payload={"value": 99})
    drain()
    incs = client.get("/incidents").json()
    assert len(incs) == 1 and incs[0]["event_count"] == 20


def test_ack_resolve_flow_and_new_incident_after_resolve(client):
    client.post("/rules", json=TEMP_RULE); send(client, payload={"value": 99}); drain()
    iid = client.get("/incidents").json()[0]["id"]
    assert client.post(f"/incidents/{iid}/ack").json()["state"] == "acknowledged"
    assert client.post(f"/incidents/{iid}/ack").status_code == 409
    assert client.post(f"/incidents/{iid}/resolve").json()["state"] == "resolved"
    send(client, payload={"value": 99}); drain()
    assert len(client.get("/incidents").json()) == 2


def test_event_type_rule(client):
    client.post("/rules", json={"name": "Door", "type": "event_type", "config": {"event_type": "door_open"}})
    send(client, type="door_open", payload={}); drain()
    assert len(client.get("/incidents").json()) == 1


def test_silence_rule(client):
    client.post("/rules", json={"name": "Silent", "type": "silence", "config": {"seconds": 60}})
    send(client); drain()
    with SessionLocal() as db:
        worker.check_silence(db, now=utcnow() + timedelta(seconds=30))
        assert db.query(Incident).count() == 0
        worker.check_silence(db, now=utcnow() + timedelta(seconds=120))
        worker.check_silence(db, now=utcnow() + timedelta(seconds=130))  # no duplicate
        assert db.query(Incident).count() == 1
        assert db.get(Device, "dev-1").status == "offline"


def test_crashed_worker_event_is_recovered(client):
    client.post("/rules", json=TEMP_RULE); send(client, payload={"value": 99})
    with SessionLocal() as db:
        worker.claim_batch(db)  # worker "dies" right after claiming
        assert worker.run_once(db) == 0  # still 'processing', not yet considered stuck
        e = db.query(Event).first(); e.claimed_at = utcnow() - timedelta(seconds=300); db.commit()
        assert worker.run_once(db) == 1
    assert len(client.get("/incidents").json()) == 1


def test_processing_failure_is_retried_then_marked_failed(client, monkeypatch):
    send(client)
    monkeypatch.setattr(worker, "evaluate_event", lambda db, ev: (_ for _ in ()).throw(RuntimeError("boom")))
    with SessionLocal() as db:
        for _ in range(worker.MAX_ATTEMPTS): worker.run_once(db)
        e = db.query(Event).first()
        assert e.status == "failed" and e.attempts == 5 and "boom" in e.last_error


def test_invalid_rule_rejected(client):
    assert client.post("/rules", json={"name": "x", "type": "threshold", "config": {}}).status_code == 422


# ---- notifications, recent events, dashboard ----
from app import notifier
from app.models import Notification

def test_notification_retries_with_backoff_then_succeeds(client, monkeypatch):
    client.post("/rules", json=TEMP_RULE); send(client, payload={"value": 99}); drain()
    def boom(inc): raise RuntimeError("service down")
    monkeypatch.setattr(notifier, "send", boom)
    with SessionLocal() as db:
        assert len(client.get("/incidents").json()) == 1        # incident exists despite notifier being down
        notifier.dispatch(db)
        n = db.query(Notification).one()
        assert n.status == "pending" and n.attempts == 1 and n.next_attempt_at > utcnow()
        notifier.dispatch(db)                                    # not due yet -> no extra attempt
        assert db.query(Notification).one().attempts == 1
        monkeypatch.setattr(notifier, "send", lambda inc: None)  # service recovers
        notifier.dispatch(db, now=utcnow() + timedelta(minutes=5))
        assert db.query(Notification).one().status == "sent"

def test_notification_marked_failed_after_max_attempts(client, monkeypatch):
    client.post("/rules", json=TEMP_RULE); send(client, payload={"value": 99}); drain()
    monkeypatch.setattr(notifier, "send", lambda inc: (_ for _ in ()).throw(RuntimeError("x")))
    with SessionLocal() as db:
        t = utcnow()
        for i in range(notifier.MAX_ATTEMPTS):
            t += timedelta(hours=1); notifier.dispatch(db, now=t)
        assert db.query(Notification).one().status == "failed"

def test_recent_events_stats_and_dashboard(client):
    send(client); send(client)
    assert len(client.get("/events/recent").json()) == 2
    assert client.get("/stats").json()["devices_total"] == 1
    assert "Ops Platform" in client.get("/").text
