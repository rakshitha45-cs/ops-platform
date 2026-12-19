import logging, operator
from sqlalchemy import or_
from sqlalchemy.exc import IntegrityError
from .models import Rule, Incident, IncidentEvent, RuleEvaluation, Event, Notification, utcnow

log = logging.getLogger("rules")
OPS = {">": operator.gt, ">=": operator.ge, "<": operator.lt, "<=": operator.le, "==": operator.eq}
ACTIVE = ("open", "acknowledged")


def match_event(rule: Rule, ev: Event) -> tuple[bool, str]:
    c = rule.config
    if ev.type != c["event_type"]:
        return False, f"event type '{ev.type}' != '{c['event_type']}'"
    if rule.type == "event_type":
        return True, f"device reported event type '{ev.type}'"
    v = ev.payload.get(c["field"])
    if not isinstance(v, (int, float)) or isinstance(v, bool):
        return False, f"payload.{c['field']} missing or not a number"
    ok = OPS[c["op"]](v, c["value"])
    return ok, f"{c['field']}={v} {'matches' if ok else 'does not match'} ({c['op']} {c['value']})"


def _find_active(db, rule_id, device_id):
    return (db.query(Incident)
            .filter(Incident.rule_id == rule_id, Incident.device_id == device_id,
                    Incident.state.in_(ACTIVE)).first())


def open_or_update_incident(db, rule: Rule, device_id: str, ev: Event | None, reason: str):
    """Returns (incident, created). Repeated matches attach to the existing active incident."""
    inc, created = _find_active(db, rule.id, device_id), False
    if inc is None:
        try:
            with db.begin_nested():
                inc = Incident(rule_id=rule.id, device_id=device_id, severity=rule.severity,
                               summary=f"{rule.name}: {reason}"[:300])
                db.add(inc)
                db.flush()
            created = True
            db.add(Notification(incident_id=inc.id))  # outbox row, delivered by worker
            log.info("INCIDENT OPENED id=%s rule=%s device=%s", inc.id, rule.id, device_id)
        except IntegrityError:  # another worker won the race -> use theirs
            inc = _find_active(db, rule.id, device_id)
    if ev is not None and db.get(IncidentEvent, (inc.id, ev.event_id)) is None:
        db.add(IncidentEvent(incident_id=inc.id, event_id=ev.event_id))
        inc.event_count += 1
        inc.last_event_at = utcnow()
    return inc, created


def evaluate_event(db, ev: Event):
    rules = (db.query(Rule)
             .filter(Rule.enabled.is_(True), Rule.type.in_(["threshold", "event_type"]),
                     or_(Rule.device_id.is_(None), Rule.device_id == ev.device_id)).all())
    for r in rules:
        matched, reason = match_event(r, ev)
        inc_id = None
        if matched:
            inc, _ = open_or_update_incident(db, r, ev.device_id, ev, reason)
            inc_id = inc.id
        db.add(RuleEvaluation(rule_id=r.id, device_id=ev.device_id, event_id=ev.event_id,
                              matched=matched, reason=reason, incident_id=inc_id))
