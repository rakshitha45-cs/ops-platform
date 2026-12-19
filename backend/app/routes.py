from typing import Literal, Any
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, model_validator
from sqlalchemy import func
from sqlalchemy.orm import Session
from .db import get_db
from .models import Device, Notification, Rule, Incident, IncidentEvent, Event, RuleEvaluation, utcnow
from .rules_engine import OPS

router = APIRouter()


class RuleIn(BaseModel):
    name: str
    type: Literal["threshold", "event_type", "silence"]
    device_id: str | None = None
    config: dict[str, Any]
    severity: Literal["info", "warning", "critical"] = "warning"

    @model_validator(mode="after")
    def check_config(self):
        c = self.config
        if self.type == "threshold":
            ok = all(k in c for k in ("event_type", "field", "op", "value")) and c["op"] in OPS \
                 and isinstance(c["value"], (int, float))
            if not ok: raise ValueError("threshold needs event_type, field, op (> >= < <= ==), numeric value")
        elif self.type == "event_type":
            if "event_type" not in c: raise ValueError("event_type rule needs config.event_type")
        elif not isinstance(c.get("seconds"), (int, float)) or c["seconds"] <= 0:
            raise ValueError("silence rule needs config.seconds > 0")
        return self


def rule_out(r): return {"id": r.id, "name": r.name, "type": r.type, "device_id": r.device_id,
                         "config": r.config, "severity": r.severity, "enabled": r.enabled}

def inc_out(i): return {c.name: getattr(i, c.name) for c in Incident.__table__.columns}


@router.post("/rules", status_code=201)
def create_rule(body: RuleIn, db: Session = Depends(get_db)):
    r = Rule(**body.model_dump()); db.add(r); db.commit()
    return rule_out(r)

@router.get("/rules")
def list_rules(db: Session = Depends(get_db)):
    return [rule_out(r) for r in db.query(Rule).order_by(Rule.id)]

@router.patch("/rules/{rid}")
def toggle_rule(rid: int, enabled: bool, db: Session = Depends(get_db)):
    r = db.get(Rule, rid)
    if not r: raise HTTPException(404, "rule not found")
    r.enabled = enabled; db.commit()
    return rule_out(r)

@router.get("/incidents")
def list_incidents(state: str | None = None, db: Session = Depends(get_db)):
    q = db.query(Incident)
    if state: q = q.filter(Incident.state == state)
    return [inc_out(i) for i in q.order_by(Incident.opened_at.desc()).limit(200)]

@router.get("/incidents/{iid}")
def incident_detail(iid: int, db: Session = Depends(get_db)):
    i = db.get(Incident, iid)
    if not i: raise HTTPException(404, "incident not found")
    evs = (db.query(Event).join(IncidentEvent, IncidentEvent.event_id == Event.event_id)
           .filter(IncidentEvent.incident_id == iid).order_by(Event.ts).limit(200).all())
    why = db.query(RuleEvaluation).filter(RuleEvaluation.incident_id == iid).order_by(RuleEvaluation.id.desc()).limit(20).all()
    notes = db.query(Notification).filter(Notification.incident_id == iid).all()
    return {**inc_out(i),
            "notifications": [{"status": n.status, "attempts": n.attempts, "last_error": n.last_error} for n in notes],
            "events": [{"event_id": e.event_id, "ts": e.ts, "type": e.type, "payload": e.payload} for e in evs],
            "evaluations": [{"at": w.at, "event_id": w.event_id, "reason": w.reason} for w in why]}

def _transition(db, iid, allowed_from, new_state, field):
    i = db.get(Incident, iid)
    if not i: raise HTTPException(404, "incident not found")
    if i.state not in allowed_from:
        raise HTTPException(409, f"cannot go from '{i.state}' to '{new_state}'")
    i.state = new_state; setattr(i, field, utcnow()); db.commit()
    return inc_out(i)

@router.post("/incidents/{iid}/ack")
def ack(iid: int, db: Session = Depends(get_db)):
    return _transition(db, iid, ("open",), "acknowledged", "ack_at")

@router.post("/incidents/{iid}/resolve")
def resolve(iid: int, db: Session = Depends(get_db)):
    return _transition(db, iid, ("open", "acknowledged"), "resolved", "resolved_at")

@router.get("/events/recent")
def recent_events(limit: int = 50, db: Session = Depends(get_db)):
    rows = db.query(Event).order_by(Event.received_at.desc(), Event.event_id).limit(min(limit, 500)).all()
    return [{"event_id": e.event_id, "device_id": e.device_id, "ts": e.ts, "type": e.type,
             "payload": e.payload, "received_at": e.received_at} for e in rows]

@router.get("/events/{event_id}/evaluations")
def why_event(event_id: str, db: Session = Depends(get_db)):
    """Why was / wasn't an incident created for this event?"""
    rows = db.query(RuleEvaluation).filter(RuleEvaluation.event_id == event_id).all()
    return [{"rule_id": w.rule_id, "matched": w.matched, "reason": w.reason, "incident_id": w.incident_id} for w in rows]

@router.get("/stats")
def stats(db: Session = Depends(get_db)):
    ev = dict(db.query(Event.status, func.count()).group_by(Event.status).all())
    inc = dict(db.query(Incident.state, func.count()).group_by(Incident.state).all())
    from datetime import timedelta
    last_min = db.query(func.count()).select_from(Event).filter(Event.received_at > utcnow() - timedelta(minutes=1)).scalar()
    notif = dict(db.query(Notification.status, func.count()).group_by(Notification.status).all())
    online = db.query(func.count()).select_from(Device).filter(Device.status == "online").scalar()
    total = db.query(func.count()).select_from(Device).scalar()
    return {"devices_online": online, "devices_total": total, "notifications_by_status": notif,
            "events_by_status": ev, "incidents_by_state": inc, "events_last_minute": last_min,
            "queue_backlog": ev.get("pending", 0) + ev.get("processing", 0)}
