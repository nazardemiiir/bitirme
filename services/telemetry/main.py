"""Telemetry Service: araç konumlarını Kafka'dan okur, saklar ve haritaya canlı yayınlar.

  Kafka (route-plans, vehicle-locations, delivery-events, incidents, new-orders, order-decisions, route-updates)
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
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from kafka import KafkaConsumer, KafkaProducer
from psycopg.types.json import Jsonb
from typing import Literal

from pydantic import BaseModel, Field

from services.events import (ALL_TOPICS, KAFKA_BOOTSTRAP, POSTGRES_URL, REDIS_HOST, REDIS_PORT,
                             TOPIC_INCIDENTS, TOPIC_ORDERS)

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
CREATE TABLE IF NOT EXISTS incidents (
    id         BIGSERIAL PRIMARY KEY,
    trip_id    TEXT,
    lat        DOUBLE PRECISION,
    lon        DOUBLE PRECISION,
    radius_m   REAL,
    sim_time   TIMESTAMP,
    created_at TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE IF NOT EXISTS orders (
    id         BIGSERIAL PRIMARY KEY,
    trip_id    TEXT,
    lat        DOUBLE PRECISION,
    lon        DOUBLE PRECISION,
    sim_time   TIMESTAMP,
    created_at TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE IF NOT EXISTS reroutes (
    id               BIGSERIAL PRIMARY KEY,
    trip_id          TEXT,
    sim_time         TIMESTAMP,
    remaining_stops  INT,
    blocked_segments INT,
    solve_seconds    REAL,
    response_seconds REAL,
    total_minutes    REAL,
    routes           JSONB,
    created_at       TIMESTAMPTZ DEFAULT now()
);
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS cleared_sim_time TIMESTAMP;
ALTER TABLE vehicle_positions ADD COLUMN IF NOT EXISTS source TEXT;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS kind TEXT;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS decision TEXT;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS reason TEXT;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS extra_minutes REAL;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS vehicle INT;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS stop INT;
ALTER TABLE reroutes ADD COLUMN IF NOT EXISTS reason TEXT;
ALTER TABLE reroutes ADD COLUMN IF NOT EXISTS new_stop INT;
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
            "INSERT INTO vehicle_positions (trip_id, vehicle, lat, lon, speed_kmh, status, sim_time, source)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (event["trip_id"], event["vehicle"], event["lat"], event["lon"],
             event["speed_kmh"], event["status"], event["sim_time"], event.get("source", "simulator")))
    elif kind == "delivery":
        r.sadd(f"delivered:{event['trip_id']}", event["stop"])
        pg.execute("INSERT INTO deliveries (trip_id, vehicle, stop, sim_time) VALUES (%s, %s, %s, %s)",
                   (event["trip_id"], event["vehicle"], event["stop"], event["sim_time"]))
    elif kind == "incident":
        pg.execute("INSERT INTO incidents (trip_id, lat, lon, radius_m, sim_time) VALUES (%s, %s, %s, %s, %s)",
                   (event["trip_id"], event["lat"], event["lon"], event["radius_m"], event.get("sim_time")))
        update_plan(r, event["trip_id"], lambda p: p.setdefault("incidents", []).append(
            {"lat": event["lat"], "lon": event["lon"], "radius_m": event["radius_m"]}))
    elif kind == "incident_removed":
        # Yol açıldı: Routing servisinin kaldırdığı kaza
        inc = event["incident"]
        pg.execute("UPDATE incidents SET cleared_sim_time = %s WHERE id = (SELECT id FROM incidents"
                   " WHERE trip_id = %s AND lat = %s AND lon = %s AND cleared_sim_time IS NULL ORDER BY id LIMIT 1)",
                   (event.get("sim_time"), event["trip_id"], inc["lat"], inc["lon"]))

        def drop(p):
            lst = p.get("incidents", [])
            for k, i in enumerate(lst):
                if i["lat"] == inc["lat"] and i["lon"] == inc["lon"]:
                    del lst[k]
                    break
        update_plan(r, event["trip_id"], drop)
    elif kind == "order_decision":
        # Dinamik sipariş kabulü: bugün mü (kabul), ertesi gün mü?
        pg.execute(
            "INSERT INTO orders (trip_id, lat, lon, sim_time, kind, decision, reason, extra_minutes, vehicle, stop)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (event["trip_id"], event["lat"], event["lon"], event.get("sim_time"), event["kind"],
             event["decision"], event["reason"], event.get("extra_minutes"), event.get("vehicle"), event.get("stop")))
        if event["decision"] == "next_day":
            update_plan(r, event["trip_id"], lambda p: p.setdefault("deferred", []).append(
                {"lat": event["lat"], "lon": event["lon"], "kind": event["kind"], "reason": event["reason"]}))
    elif kind == "reroute":
        pg.execute(
            "INSERT INTO reroutes (trip_id, sim_time, remaining_stops, blocked_segments, solve_seconds,"
            " response_seconds, total_minutes, routes, reason, new_stop)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (event["trip_id"], event["sim_time"], len(event["remaining_stops"]), event["blocked_road_segments"],
             event["solve_seconds"], event["response_seconds"], event["total_minutes"], Jsonb(event["routes"]),
             event.get("reason"), event.get("new_stop")))

        def apply(p):
            p["reroute"] = [{"vehicle": rt["vehicle"], "path": rt["path"], "stop_order": rt["stop_order"]}
                            for rt in event["routes"]]
            if event.get("stops"):
                p.setdefault("base_stops", len(p["stops"]))   # ilk plandaki durak sayısı
                p["stops"] = event["stops"]        # yeni siparişler planın durak listesine eklenir
        update_plan(r, event["trip_id"], apply)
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


def update_plan(r: redis.Redis, trip_id: str, change):
    """Redis'teki son planı günceller (sayfa yenilenince kazalar ve yeni rotalar da görünsün)."""
    raw = r.get("plan:latest")
    if raw:
        plan = json.loads(raw)
        if plan["trip_id"] == trip_id:
            change(plan)
            r.set("plan:latest", json.dumps(plan))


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
    global producer
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    stop = threading.Event()
    worker = threading.Thread(target=consume_forever, args=(asyncio.get_running_loop(), stop), daemon=True)
    worker.start()
    yield
    stop.set()
    worker.join(timeout=3)
    producer.close()


app = FastAPI(title="Rota Optimizasyonu – Telemetry Service", version="0.1.0", lifespan=lifespan)
rds = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
producer: KafkaProducer | None = None


class IncidentIn(BaseModel):
    lat: float = Field(..., ge=40.49, le=40.92)
    lon: float = Field(..., ge=-74.27, le=-73.68)
    radius_m: float = Field(300, ge=50, le=2000)


class OrderIn(BaseModel):
    lat: float = Field(..., ge=40.49, le=40.92)     # adres New York içinde olmalı
    lon: float = Field(..., ge=-74.27, le=-73.68)
    kind: Literal["pickup", "delivery"] = "pickup"   # alım talebi ya da teslimat siparişi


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


@app.post("/api/incidents")
def report_incident(inc: IncidentIn):
    """Haritadan bildirilen kazayı Kafka'ya yazar; Routing servisi bunu dinleyip yeniden rotalar."""
    raw = rds.get("plan:latest")
    if not raw:
        raise HTTPException(status_code=400, detail="Aktif sefer yok; önce simülatörü başlat.")
    trip_id = json.loads(raw)["trip_id"]
    times = [rds.hget(k, "sim_time") for k in rds.scan_iter("vehicle:*")]
    event = {"type": "incident", "trip_id": trip_id, "lat": inc.lat, "lon": inc.lon,
             "radius_m": inc.radius_m, "sim_time": max((t for t in times if t), default=None)}
    producer.send(TOPIC_INCIDENTS, value=json.dumps(event).encode("utf-8"), key=trip_id.encode())
    producer.flush()
    return {"status": "published", "topic": TOPIC_INCIDENTS, "event": event}


class ClearIn(BaseModel):
    lat: float
    lon: float


@app.post("/api/incidents/clear")
def clear_incident(c: ClearIn):
    """Yol açıldı: Routing servisi bu noktaya en yakın kazayı kaldırıp rotaları normale döndürür."""
    raw = rds.get("plan:latest")
    if not raw:
        raise HTTPException(status_code=400, detail="Aktif sefer yok.")
    trip_id = json.loads(raw)["trip_id"]
    times = [rds.hget(k, "sim_time") for k in rds.scan_iter("vehicle:*")]
    event = {"type": "incident_cleared", "trip_id": trip_id, "lat": c.lat, "lon": c.lon,
             "sim_time": max((t for t in times if t), default=None)}
    producer.send(TOPIC_INCIDENTS, value=json.dumps(event).encode("utf-8"), key=trip_id.encode())
    producer.flush()
    return {"status": "published", "topic": TOPIC_INCIDENTS, "event": event}


@app.post("/api/orders")
def new_order(order: OrderIn):
    """Haritadan eklenen siparişi Kafka'ya yazar; Routing servisi bugün mü yarın mı karar verir."""
    raw = rds.get("plan:latest")
    if not raw:
        raise HTTPException(status_code=400, detail="Aktif sefer yok; önce simülatörü başlat.")
    trip_id = json.loads(raw)["trip_id"]
    times = [rds.hget(k, "sim_time") for k in rds.scan_iter("vehicle:*")]
    event = {"type": "order", "kind": order.kind, "trip_id": trip_id, "lat": order.lat, "lon": order.lon,
             "sim_time": max((t for t in times if t), default=None)}
    producer.send(TOPIC_ORDERS, value=json.dumps(event).encode("utf-8"), key=trip_id.encode())
    producer.flush()
    return {"status": "published", "topic": TOPIC_ORDERS, "event": event}


@app.get("/api/trips/{trip_id}/orders")
def trip_orders(trip_id: str):
    """Bir seferdeki gün içi siparişler ve verilen kararlar (raporlama için)."""
    with psycopg.connect(POSTGRES_URL) as pg:
        rows = pg.execute("SELECT sim_time, kind, decision, reason, extra_minutes, vehicle, stop FROM orders"
                          " WHERE trip_id = %s ORDER BY id", (trip_id,)).fetchall()
    cols = ["sim_time", "kind", "decision", "reason", "extra_minutes", "vehicle", "stop"]
    return [dict(zip(cols, r)) for r in rows]


@app.get("/api/trips/{trip_id}/reroutes")
def reroutes(trip_id: str):
    """Bir seferdeki kazalar ve yeniden rotalama kayıtları."""
    with psycopg.connect(POSTGRES_URL) as pg:
        rows = pg.execute("SELECT sim_time, reason, new_stop, remaining_stops, blocked_segments, solve_seconds,"
                          " response_seconds, total_minutes FROM reroutes WHERE trip_id = %s ORDER BY id",
                          (trip_id,)).fetchall()
    cols = ["sim_time", "reason", "new_stop", "remaining_stops", "blocked_segments", "solve_seconds",
            "response_seconds", "total_minutes"]
    return [dict(zip(cols, r)) for r in rows]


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
                   (SELECT count(*) FROM vehicle_positions p WHERE p.trip_id = t.trip_id) AS positions,
                   (SELECT count(*) FROM reroutes x WHERE x.trip_id = t.trip_id) AS reroutes,
                   (SELECT count(*) FROM orders o WHERE o.trip_id = t.trip_id AND o.decision = 'today') AS orders_today,
                   (SELECT count(*) FROM orders o WHERE o.trip_id = t.trip_id AND o.decision = 'next_day') AS orders_next_day
            FROM trips t ORDER BY t.created_at DESC LIMIT %s""", (limit,)).fetchall()
    cols = ["trip_id", "departure", "num_vehicles", "num_stops", "total_minutes", "delivered", "positions",
            "reroutes", "orders_today", "orders_next_day"]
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
