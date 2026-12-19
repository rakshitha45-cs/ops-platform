import logging, time, os
from datetime import timedelta
from sqlalchemy import select
from .db import SessionLocal, engine, Base
from .models import Event, Device, Rule, RuleEvaluation, utcnow
from . import notifier
from .rules_engine import evaluate_event, open_or_update_incident

log = logging.getLogger("worker")
MAX_ATTEMPTS = 5
STUCK_AFTER_S = 60          # 'processing' longer than this => worker died, retry
OFFLINE_AFTER_S = int(os.getenv("OFFLINE_AFTER_S", "30"))


def recover_stuck(db) -> int:
    cutoff = utcnow() - timedelta(seconds=STUCK_AFTER_S)
    stuck = db.query(Event).filter(Event.status == "processing", Event.claimed_at < cutoff).all()
    for e in stuck:
        e.status = "pending"
        log.warning("recovering stuck event %s (worker likely crashed)", e.event_id)
    db.commit()
    return len(stuck)


def claim_batch(db, n=50) -> list[Event]:
    # On Postgres: FOR UPDATE SKIP LOCKED lets many workers pull different rows. SQLite ignores it.
    q = (select(Event).where(Event.status == "pending")
         .order_by(Event.received_at).limit(n).with_for_update(skip_locked=True))
    evs = list(db.scalars(q))
    for e in evs:
        e.status, e.claimed_at, e.attempts = "processing", utcnow(), e.attempts + 1
    db.commit()
    return evs


def process_event(db, ev: Event):
    try:
        with db.begin_nested():
            evaluate_event(db, ev)
        ev.status, ev.last_error = "done", None
    except Exception as e:
        ev.status = "failed" if ev.attempts >= MAX_ATTEMPTS else "pending"
        ev.last_error = str(e)[:500]
        log.exception("processing failed event=%s attempt=%s -> %s", ev.event_id, ev.attempts, ev.status)
    db.commit()


def check_silence(db, now=None):
    now = now or utcnow()
    for d in db.query(Device).filter(Device.status == "online", Device.last_seen < now - timedelta(seconds=OFFLINE_AFTER_S)):
        d.status = "offline"
        log.info("device %s marked offline", d.id)
    for r in db.query(Rule).filter(Rule.enabled.is_(True), Rule.type == "silence"):
        q = db.query(Device)
        if r.device_id:
            q = q.filter(Device.id == r.device_id)
        for d in q:
            silent = (now - d.last_seen).total_seconds()
            if silent > r.config["seconds"]:
                reason = f"no data for {int(silent)}s (limit {r.config['seconds']}s)"
                inc, created = open_or_update_incident(db, r, d.id, None, reason)
                if created:  # log only when a new incident opens (avoid noise every tick)
                    db.add(RuleEvaluation(rule_id=r.id, device_id=d.id, matched=True, reason=reason, incident_id=inc.id))
    db.commit()


def run_once(db) -> int:
    recover_stuck(db)
    evs = claim_batch(db)
    for e in evs:
        process_event(db, e)
    return len(evs)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    Base.metadata.create_all(engine)
    log.info("worker started")
    last_silence = 0.0
    while True:
        try:
            with SessionLocal() as db:
                n = run_once(db)
                notifier.dispatch(db)
                if time.time() - last_silence > 5:
                    check_silence(db)
                    last_silence = time.time()
            if n == 0:
                time.sleep(0.5)
        except Exception:
            log.exception("worker loop error (DB down?) - retrying in 3s")
            time.sleep(3)


if __name__ == "__main__":
    main()
