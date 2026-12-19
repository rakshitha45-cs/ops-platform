"""Device simulator: sends events, goes offline, buffers locally, reconnects, replays.
Usage: python simulator.py --devices 5 --url http://localhost:8000
Replay deliberately shuffles buffered events (out-of-order) and re-sends some (duplicates).
Also injects occasional malformed events and temperature spikes."""
import argparse, random, threading, time, uuid
from datetime import datetime, timezone
import httpx


def iso():
    return datetime.now(timezone.utc).isoformat()


class SimDevice(threading.Thread):
    def __init__(self, dev_id, a):
        super().__init__(daemon=True)
        self.id, self.a = dev_id, a
        self.client = httpx.Client(timeout=5)
        self.buffer, self.offline = [], False
        self.next_offline = time.time() + random.uniform(0.5, 1.5) * a.offline_after
        self.back_at = 0

    def log(self, msg):
        print(f"[{time.strftime('%H:%M:%S')}] {self.id}: {msg}", flush=True)

    def make_event(self):
        spike = random.random() < self.a.spike_rate
        v = random.uniform(85, 110) if spike else random.gauss(25, 2)
        return {"event_id": str(uuid.uuid4()), "device_id": self.id, "ts": iso(),
                "type": "temperature", "payload": {"value": round(v, 1)}}

    def post(self, batch):
        try:
            r = self.client.post(self.a.url + "/events", json=batch)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            self.log(f"send failed ({type(e).__name__}) - keeping events buffered")
            return None

    def run(self):
        while True:
            t, ev = time.time(), self.make_event()
            if not self.offline and t >= self.next_offline:
                self.offline, self.back_at = True, t + self.a.offline_for
                self.log(f"GOING OFFLINE for {self.a.offline_for}s (buffering locally)")
            if self.offline and t >= self.back_at:
                self.offline = False
                self.next_offline = t + random.uniform(0.5, 1.5) * self.a.offline_after
                self.log(f"RECONNECTED - replaying {len(self.buffer)} buffered events")
            pending = self.buffer + [ev]
            if self.offline:
                self.buffer = pending[-5000:]
            else:
                batch = list(pending)
                if len(pending) > 1:
                    random.shuffle(batch)                                    # out-of-order replay
                    batch += random.sample(batch, min(3, len(batch)))        # duplicate delivery
                if random.random() < 0.03:
                    batch.append({"device_id": self.id, "type": "temperature"})   # malformed
                if random.random() < 0.05:
                    batch.append(ev)                                         # duplicate
                res = self.post(batch)
                if res is not None:
                    self.buffer = []
                    if len(pending) > 1 or res["rejected"]:
                        self.log(f"delivered: accepted={res['accepted']} duplicates={res['duplicates']} rejected={len(res['rejected'])}")
                else:
                    self.buffer = pending[-5000:]
            time.sleep(self.a.interval)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://localhost:8000")
    p.add_argument("--devices", type=int, default=5)
    p.add_argument("--interval", type=float, default=1.0, help="seconds between events")
    p.add_argument("--offline-after", type=float, default=30, help="avg seconds online before an outage")
    p.add_argument("--offline-for", type=float, default=15, help="outage length in seconds")
    p.add_argument("--spike-rate", type=float, default=0.03)
    a = p.parse_args()
    for i in range(a.devices):
        SimDevice(f"sim-{i+1:03d}", a).start()
        time.sleep(0.2)
    print(f"{a.devices} simulated devices running against {a.url}. Ctrl+C to stop.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
