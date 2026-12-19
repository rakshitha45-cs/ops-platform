import asyncio, json, logging
from datetime import datetime
from fastapi import APIRouter
from fastapi.responses import StreamingResponse
from .db import SessionLocal
from .models import Event, Device, Incident, utcnow
from .routes import stats, inc_out

log = logging.getLogger("stream")
router = APIRouter()


def _enc(o):
    if isinstance(o, datetime):
        return o.isoformat() + "Z"   # stored as naive UTC
    return str(o)


def snapshot():
    with SessionLocal() as db:
        devices = [{"id": d.id, "status": d.status, "last_seen": d.last_seen, "last_event_ts": d.last_event_ts}
                   for d in db.query(Device).order_by(Device.id)]
        incidents = [inc_out(i) for i in db.query(Incident).order_by(Incident.opened_at.desc()).limit(50)]
        return {"devices": devices, "incidents": incidents, "stats": stats(db)}


def new_events(cursor, seen):
    with SessionLocal() as db:
        rows = (db.query(Event).filter(Event.received_at >= cursor)
                .order_by(Event.received_at, Event.event_id).limit(1000).all())
    fresh = [r for r in rows if r.event_id not in seen]
    if fresh:
        cursor = rows[-1].received_at
        seen = {r.event_id for r in rows if r.received_at == cursor}
    out = [{"event_id": e.event_id, "device_id": e.device_id, "ts": e.ts, "type": e.type,
            "payload": e.payload, "received_at": e.received_at} for e in fresh]
    return out, cursor, seen


@router.get("/stream")
async def stream():
    """Server-Sent Events. Browser auto-reconnects; on reconnect the first message is a full snapshot."""
    async def gen():
        cursor, seen, last, idle = utcnow(), set(), None, 0
        yield "retry: 2000\n\n"
        while True:
            try:
                evs, cursor, seen = await asyncio.to_thread(new_events, cursor, seen)
                snap = json.dumps(await asyncio.to_thread(snapshot), default=_enc)
            except Exception:
                log.exception("stream poll failed (DB down?)")
                await asyncio.sleep(2)
                continue
            if evs:
                yield f"event: events\ndata: {json.dumps(evs, default=_enc)}\n\n"
            if snap != last:
                last = snap
                yield f"event: state\ndata: {snap}\n\n"
            else:
                idle += 1
                if idle % 15 == 0:
                    yield ": ping\n\n"
            await asyncio.sleep(1)
    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
