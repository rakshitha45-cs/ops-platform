import logging
from fastapi import FastAPI, Request, Depends
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from .db import engine, get_db, Base
from .models import Device, Event, utcnow
from .schemas import EventIn

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("ingest")

MAX_BATCH = 1000
app = FastAPI(title="Ops Platform")


@app.on_event("startup")
def init_db():
    Base.metadata.create_all(engine)


@app.get("/health")
def health(db: Session = Depends(get_db)):
    try:
        db.execute(text("SELECT 1"))
        return {"status": "ok", "db": "up"}
    except Exception as e:
        log.error("health check failed: %s", e)
        return JSONResponse({"status": "degraded", "db": "down"}, status_code=503)


@app.post("/events", status_code=202)
async def ingest(request: Request, db: Session = Depends(get_db)):
    """Accepts a single event, a list of events, or {"events": [...]}.
    Each event is validated and stored independently, so one bad event
    never blocks the rest of a reconnect burst."""
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "body is not valid JSON"}, status_code=400)

    if isinstance(body, dict) and "events" in body:
        body = body["events"]
    if isinstance(body, dict):
        body = [body]
    if not isinstance(body, list):
        return JSONResponse({"error": "expected an event or a list of events"}, status_code=400)
    if len(body) > MAX_BATCH:
        return JSONResponse({"error": f"batch too large (max {MAX_BATCH})"}, status_code=413)

    accepted, duplicates, rejected = [], [], []
    now = utcnow()

    for i, raw in enumerate(body):
        try:
            ev = EventIn.model_validate(raw)
        except ValidationError as e:
            reason = "; ".join(f"{'.'.join(map(str, x['loc']))}: {x['msg']}" for x in e.errors())
            rejected.append({"index": i, "error": reason})
            log.warning("rejected event index=%s reason=%s", i, reason)
            continue

        try:
            # SAVEPOINT: a duplicate only rolls back this one insert, not the whole batch.
            with db.begin_nested():
                db.add(Event(event_id=ev.event_id, device_id=ev.device_id, ts=ev.ts,
                             type=ev.type, payload=ev.payload, received_at=now))
                db.flush()
        except IntegrityError:
            duplicates.append(ev.event_id)
            log.info("duplicate event_id=%s device=%s", ev.event_id, ev.device_id)
            continue

        # Auto-register unknown devices; last_seen = when we heard from it,
        # last_event_ts = max device-side timestamp (so late events can't move it backwards).
        dev = db.get(Device, ev.device_id)
        if dev is None:
            dev = Device(id=ev.device_id, last_seen=now, last_event_ts=ev.ts)
            db.add(dev)
        else:
            dev.last_seen = now
            dev.status = "online"
            if dev.last_event_ts is None or ev.ts > dev.last_event_ts:
                dev.last_event_ts = ev.ts
        accepted.append(ev.event_id)

    db.commit()
    log.info("batch size=%s accepted=%s duplicates=%s rejected=%s",
             len(body), len(accepted), len(duplicates), len(rejected))
    return {"accepted": len(accepted), "duplicates": len(duplicates), "rejected": rejected}


@app.get("/devices")
def list_devices(db: Session = Depends(get_db)):
    return [{"id": d.id, "name": d.name, "location": d.location, "status": d.status,
             "last_seen": d.last_seen, "last_event_ts": d.last_event_ts}
            for d in db.query(Device).order_by(Device.id)]


from .routes import router  # noqa: E402
app.include_router(router)

from pathlib import Path  # noqa: E402
from fastapi.responses import FileResponse  # noqa: E402
from .stream import router as stream_router  # noqa: E402
app.include_router(stream_router)


@app.get("/", include_in_schema=False)
def dashboard():
    return FileResponse(Path(__file__).parent / "static" / "index.html")
