import logging, os
from datetime import timedelta
import httpx
from .models import Notification, Incident, utcnow

log = logging.getLogger("notifier")
WEBHOOK_URL = os.getenv("WEBHOOK_URL", "")   # empty => just log a fake notification
MAX_ATTEMPTS = 6


def send(inc: Incident):
    payload = {"incident_id": inc.id, "device_id": inc.device_id, "severity": inc.severity,
               "state": inc.state, "summary": inc.summary}
    if not WEBHOOK_URL:
        log.info("NOTIFY (no WEBHOOK_URL set, simulated) %s", payload)
        return
    httpx.post(WEBHOOK_URL, json=payload, timeout=5).raise_for_status()


def dispatch(db, now=None):
    """Deliver pending notifications. Failures back off exponentially and never affect incidents."""
    now = now or utcnow()
    due = (db.query(Notification)
           .filter(Notification.status == "pending", Notification.next_attempt_at <= now)
           .order_by(Notification.id).limit(20).all())
    for n in due:
        inc = db.get(Incident, n.incident_id)
        try:
            send(inc)
            n.status, n.sent_at, n.last_error = "sent", now, None
            log.info("notification sent incident=%s", n.incident_id)
        except Exception as e:
            n.attempts += 1
            n.last_error = str(e)[:300]
            if n.attempts >= MAX_ATTEMPTS:
                n.status = "failed"
                log.error("notification FAILED permanently incident=%s: %s", n.incident_id, e)
            else:
                n.next_attempt_at = now + timedelta(seconds=5 * 2 ** n.attempts)
                log.warning("notification failed incident=%s attempt=%s, retry at %s: %s",
                            n.incident_id, n.attempts, n.next_attempt_at, e)
        db.commit()
