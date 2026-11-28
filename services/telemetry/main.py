"""Telemetry Service: araç konumlarını Kafka'dan okur, saklar ve haritaya canlı yayınlar.

  Kafka (vehicle-locations, delivery-events, route-plans)
        │  arka planda çalışan consumer
        ▼
  Redis       → her aracın SON konumu (anlık sorgu için, çok hızlı)
  PostgreSQL  → tüm konum geçmişi, teslimatlar ve seferler (kalıcı kayıt, raporlama)
  WebSocket   → tarayıcıdaki canlı haritaya anında iletim

Çalıştırma: python run_telemetry.py  →  http://127.0.0.1:8001
"""
import asyncio
import json
import threading
from contextlib import asynccontextmanager
from pathlib import Path

import psycopg
import redis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from kafka import KafkaConsumer
from psycopg.types.json import Jsonb

from services.events import (ALL_TOPICS, KAFKA_BOOTSTRAP, POSTGRES_URL, REDIS_HOST, REDIS_PORT,
                             TOPIC_DELIVERIES, TOPIC_LOCATIONS, TOPIC_PLANS)

STATIC = Path(__file__).resolve().parent / "static"

SCHEMA = """
CREATE TABLE IF NOT EXISTS trips (
    trip_id      TEXT PRIMARY KEY,
    departure    TIMESTAMP,
    num_vehicles INT,
    num_stops    INT,
    total_minutes REAL,
    plan         JSONB,
    created_at   TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE IF NOT EXISTS vehicle_positions (
    id         BIGSERIAL PRIMARY KEY,
    trip_id    TEXT,
    vehicle    INT,
    lat        DOUBLE PRECISION,
    lon        DOUBLE PRECISION,
    speed_kmh  REAL,
    status     TEXT,
    sim_time   TIMESTAMP,
    created_at TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_positions_trip ON vehicle_positions (trip_id, vehicle, sim_time);
CREATE TABLE IF NOT EXISTS deliveries (
    id         BIGSERIAL PRIMARY KEY,
    trip_id    TEXT,
    vehicle    INT,
    stop       INT,
    sim_time   TIMESTAMP,
    created_at TIMESTAMPTZ DEFAULT now()
);
"""


# ---------------- WebSocket yayını ----------------
class Hub:
    """Bağlı tarayıcıların listesi; gelen her olayı hepsine gönderir."""

    def __init__(self):
        self.clients: set[WebSocket] = set()

    async def broadcast(self, event: dict):
        text = json.dumps(event)
        for ws in list(self.clients):
            try:
                await ws.send_text(text)
            except Exception:
                self.clients.discard(ws)


hub = Hub()
stats = {"events": 0, "errors": 0}


# ---------------- Kafka consumer ----------------
def store(event: dict, r: redis.Redis, pg: psycopg.Connection):
    kind = event.get("type")
    if kind == "location":
        r.hset(f"vehicle:{event['vehicle']}", mapping={
            "trip_id": event["trip_id"], "lat": event["lat"], "lon": event["lon"],
            "speed_kmh": event["speed_kmh"], "status": event["status"],
            "next_stop": event["next_stop"] if event["next_stop"] is not None else "",
            "sim_time": event["sim_time"],
        })
        pg.execute(
            "INSERT INTO vehicle_positions (trip_id, vehicle, lat, lon, speed_kmh, status, sim_time)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s)",
            (event["trip_id"], event["vehicle"], event["lat"], event["lon"],
             event["speed_kmh"], event["status"], event["sim_time"]))
    elif kind == "delivery":
        r.sadd(f"delivered:{event['trip_id']}", event["stop"])
        pg.execute("INSERT INTO deliveries (trip_id, vehicle, stop, sim_time) VALUES (%s, %s, %s, %s)",
                   (event["trip_id"], event["vehicle"], event["stop"], event["sim_time"]))
    elif kind == "plan":
        # yeni sefer: eski araç konumlarını temizle, planı sakla
        for key in r.scan_iter("vehicle:*"):
            r.delete(key)
        r.set("plan:latest", json.dumps(event))
        pg.execute(
            "INSERT INTO trips (trip_id, departure, num_vehicles, num_stops, total_minutes, plan)"
            " VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (trip_id) DO NOTHING",
            (event["trip_id"], event["departure"], len(event["routes"]), len(event["stops"]),
             event["total_minutes"], Jsonb(event)))


def consume_forever(loop: asyncio.AbstractEventLoop, stop: threading.Event):
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    pg = psycopg.connect(POSTGRES_URL, autocommit=True)
    consumer = KafkaConsumer(*ALL_TOPICS, bootstrap_servers=KAFKA_BOOTSTRAP,
                             group_id="telemetry-service", auto_offset_reset="latest")
    print("Telemetri: Kafka dinleniyor →", ", ".join(ALL_TOPICS))
    while not stop.is_set():
        batch = consumer.poll(timeout_ms=500)
        for records in batch.values():
            for rec in records:
                try:
                    event = json.loads(rec.value)
                    store(event, r, pg)
                    stats["events"] += 1
                    asyncio.run_coroutine_threadsafe(hub.broadcast(event), loop)
                except Exception as e:
                    stats["errors"] += 1
                    print("Olay işlenemedi:", e)
    consumer.close()
    pg.close()


@asynccontextmanager
async def lifespan(app: FastAPI):
    with psycopg.connect(POSTGRES_URL, autocommit=True) as pg:
        pg.execute(SCHEMA)
    stop = threading.Event()
    worker = threading.Thread(target=consume_forever, args=(asyncio.get_running_loop(), stop), daemon=True)
    worker.start()
    yield
    stop.set()
    worker.join(timeout=3)


app = FastAPI(title="Rota Optimizasyonu – Telemetry Service", version="0.1.0", lifespan=lifespan)
rds = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


# ---------------- Uç noktalar ----------------
@app.get("/", include_in_schema=False)
def live_page():
    return FileResponse(STATIC / "live.html")


@app.get("/health")
def health():
    return {"status": "ok", "events_processed": stats["events"], "errors": stats["errors"],
            "websocket_clients": len(hub.clients)}


@app.get("/api/plan")
def latest_plan():
    """Son sefer planı (harita açılınca rotaları çizmek için)."""
    raw = rds.get("plan:latest")
    if not raw:
        return None
    plan = json.loads(raw)
    plan["delivered"] = sorted(int(s) for s in rds.smembers(f"delivered:{plan['trip_id']}"))
    return plan


@app.get("/api/vehicles")
def vehicles():
    """Her aracın son konumu — Redis'ten okunur."""
    out = []
    for key in rds.scan_iter("vehicle:*"):
        v = rds.hgetall(key)
        out.append({"vehicle": int(key.split(":")[1]), "trip_id": v["trip_id"],
                    "lat": float(v["lat"]), "lon": float(v["lon"]), "speed_kmh": float(v["speed_kmh"]),
                    "status": v["status"], "next_stop": int(v["next_stop"]) if v["next_stop"] else None,
                    "sim_time": v["sim_time"]})
    return sorted(out, key=lambda v: v["vehicle"])


@app.get("/api/trips")
def trips(limit: int = 10):
    """Geçmiş seferler ve özet istatistikleri — PostgreSQL'den okunur."""
    with psycopg.connect(POSTGRES_URL) as pg:
        rows = pg.execute("""
            SELECT t.trip_id, t.departure, t.num_vehicles, t.num_stops, t.total_minutes,
                   (SELECT count(*) FROM deliveries d WHERE d.trip_id = t.trip_id) AS delivered,
                   (SELECT count(*) FROM vehicle_positions p WHERE p.trip_id = t.trip_id) AS positions
            FROM trips t ORDER BY t.created_at DESC LIMIT %s""", (limit,)).fetchall()
    cols = ["trip_id", "departure", "num_vehicles", "num_stops", "total_minutes", "delivered", "positions"]
    return [dict(zip(cols, r)) for r in rows]


@app.get("/api/trips/{trip_id}/track/{vehicle}")
def track(trip_id: str, vehicle: int):
    """Bir aracın sefer boyunca izlediği yol (konum geçmişi)."""
    with psycopg.connect(POSTGRES_URL) as pg:
        rows = pg.execute("SELECT lat, lon, sim_time FROM vehicle_positions"
                          " WHERE trip_id = %s AND vehicle = %s ORDER BY sim_time, id",
                          (trip_id, vehicle)).fetchall()
    return [{"lat": a, "lon": b, "sim_time": t.isoformat()} for a, b, t in rows]


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    hub.clients.add(ws)
    try:
        while True:
            await ws.receive_text()   # istemciden mesaj beklemiyoruz; bağlantıyı açık tutar
    except WebSocketDisconnect:
        pass
    finally:
        hub.clients.discard(ws)
