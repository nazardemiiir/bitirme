"""Sürücü Giriş Servisi (Driver Gateway): telefondaki sürücü uygulamasının bağlandığı kapı.

  Telefon (gerçek GPS, tarayıcı) ──HTTPS──► bu servis ──► Kafka [vehicle-locations]  konum
                                                     ├──► Kafka [delivery-events]    "Teslim edildi"
                                                     └──► Kafka [incidents]          "Yol kapalı" / "Yol açıldı"

Sistemin geri kalanı (Telemetri, Routing, harita) bu mesajların simülatörden mi telefondan mı
geldiğini bilmez: format aynıdır. Gerçek GPS'in sisteme nasıl bağlanacağını gösteren köprü budur.

DEMO NOTU: Yol ağı ve plan New York'ta, telefon ise Türkiye'de. DEMO_SHIFT açıkken telefonun
hareketi (kaç metre, hangi yöne gittiği) aracın New York'taki konumuna aynen uygulanır.
Gerçek bir kurulumda DEMO_SHIFT = False olur ve koordinatlar olduğu gibi gönderilir.

Çalıştırma: python run_driver.py   (telefonda: https://<bilgisayarın IP'si>:8443)
"""
import json
import math
import time
from datetime import datetime, timedelta
from pathlib import Path

import redis
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from kafka import KafkaProducer
from pydantic import BaseModel, Field

from services.events import (KAFKA_BOOTSTRAP, REDIS_HOST, REDIS_PORT, TOPIC_DELIVERIES, TOPIC_INCIDENTS,
                             TOPIC_LOCATIONS)

DELIVER_RADIUS_M = 75   # "Teslim edildi" ancak durağa bu kadar yakınken kabul edilir (GPS sapması payı)
DEMO_SHIFT = True        # telefon hareketini New York'taki araca taşı (yukarıdaki nota bak)
STATIC = Path(__file__).parent / "static"

app = FastAPI(title="Sürücü Giriş Servisi")
rds = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
sessions: dict[int, dict] = {}     # araç → {trip, telefon başlangıç noktası, haritadaki başlangıç noktası, saat}


def dist_m(a, b):
    p = math.pi / 180
    h = (math.sin((b[0] - a[0]) * p / 2) ** 2
         + math.cos(a[0] * p) * math.cos(b[0] * p) * math.sin((b[1] - a[1]) * p / 2) ** 2)
    return 12742000 * math.asin(math.sqrt(h))


def active_plan() -> dict:
    raw = rds.get("plan:latest")
    if not raw:
        raise HTTPException(status_code=400, detail="Aktif sefer yok. Önce bilgisayarda simülatörü başlat.")
    return json.loads(raw)


def send(topic, event, key):
    producer.send(topic, value=json.dumps(event).encode("utf-8"), key=str(key).encode())
    producer.flush()


def route_of(plan, vehicle) -> list[int]:
    """Aracın güncel durak sırası (yeniden rotalama olduysa en son rota)."""
    for rt in plan.get("reroute") or []:
        if rt["vehicle"] == vehicle and rt.get("stop_order") is not None:
            return rt["stop_order"]
    for rt in plan["routes"]:
        if rt["vehicle"] == vehicle:
            return rt["stop_order"]
    return []


def vehicle_path(plan, vehicle) -> list:
    """Aracın sokak sokak güncel güzergâhı (yeniden rotalama olduysa yeni rota)."""
    for rt in plan.get("reroute") or []:
        if rt["vehicle"] == vehicle and rt.get("path"):
            return rt["path"]
    for rt in plan["routes"]:
        if rt["vehicle"] == vehicle and rt.get("path"):
            return rt["path"]
    return []


def point_ahead(path, pos, meters=600):
    """Güzergâh üzerinde aracın yaklaşık `meters` önündeki nokta ("önümdeki yol kapalı")."""
    if len(path) < 2:
        return pos
    i = min(range(len(path)), key=lambda k: dist_m(path[k], pos))
    left = meters
    while i < len(path) - 1:
        d = dist_m(path[i], path[i + 1])
        if d >= left:
            f = left / d
            return [path[i][0] + (path[i + 1][0] - path[i][0]) * f, path[i][1] + (path[i + 1][1] - path[i][1]) * f]
        left -= d
        i += 1
    return path[-1]


def next_stop(plan, vehicle):
    delivered = {int(s) for s in rds.smembers(f"delivered:{plan['trip_id']}")}
    for s in route_of(plan, vehicle):
        if s > 0 and s not in delivered:
            return s
    return None


def session(plan, vehicle):
    s = sessions.get(vehicle)
    if not s or s["trip"] != plan["trip_id"]:
        v = rds.hgetall(f"vehicle:{vehicle}")
        start = [float(v["lat"]), float(v["lon"])] if v.get("trip_id") == plan["trip_id"] else list(plan["depot"])
        times = [rds.hget(k, "sim_time") for k in rds.scan_iter("vehicle:*")]
        clock = max((t for t in times if t), default=None) or plan["departure"]
        s = sessions[vehicle] = {"trip": plan["trip_id"], "phone0": None, "map0": start, "pos": start,
                                 "sim0": datetime.fromisoformat(clock), "real0": time.time(), "last": None}
    return s


def sim_time(s):
    return (s["sim0"] + timedelta(seconds=time.time() - s["real0"])).isoformat(timespec="seconds")


def to_map(s, lat, lon):
    """Telefon koordinatını haritadaki konuma çevirir (DEMO_SHIFT kapalıysa olduğu gibi)."""
    if not DEMO_SHIFT:
        return [lat, lon]
    if s["phone0"] is None:
        s["phone0"] = [lat, lon]
    dlat = lat - s["phone0"][0]
    dlon = (lon - s["phone0"][1]) * math.cos(math.radians(lat)) / math.cos(math.radians(s["map0"][0]))
    return [s["map0"][0] + dlat, s["map0"][1] + dlon]


def status_for(plan, vehicle, s):
    ns = next_stop(plan, vehicle)
    info = {"trip_id": plan["trip_id"], "vehicle": vehicle, "position": s["pos"], "next_stop": ns,
            "next_stop_pos": None, "distance_m": None,
            "delivered": len(rds.smembers(f"delivered:{plan['trip_id']}")), "total_stops": len(plan["stops"]),
            "delivered_stops": sorted(int(x) for x in rds.smembers(f"delivered:{plan['trip_id']}")),
            "incidents": plan.get("incidents", []), "depot": plan["depot"],
            "route": [s_ for s_ in route_of(plan, vehicle) if s_ > 0],
            "my_stops": [{"n": n, "pos": plan["stops"][n - 1]} for n in route_of(plan, vehicle)
                         if 0 < n <= len(plan["stops"])],
            "path": vehicle_path(plan, vehicle)}
    if ns:
        p = plan["stops"][ns - 1]
        info.update(next_stop_pos=p, distance_m=round(dist_m(s["pos"], p)))
    info["can_deliver"] = info["distance_m"] is not None and info["distance_m"] <= DELIVER_RADIUS_M
    info["deliver_radius_m"] = DELIVER_RADIUS_M
    return info


class LocationIn(BaseModel):
    vehicle: int = Field(..., ge=1)
    lat: float = Field(..., ge=-90, le=90)
    lon: float = Field(..., ge=-180, le=180)
    accuracy_m: float | None = None
    speed_mps: float | None = None
    manual: bool = False      # telefon yoksa: konum haritaya tıklanarak verilir (koordinat zaten haritadaki konum)


class VehicleIn(BaseModel):
    vehicle: int = Field(..., ge=1)


@app.get("/")
def page():
    return FileResponse(STATIC / "driver.html")


@app.get("/api/vehicles")
def vehicles():
    plan = active_plan()
    return {"trip_id": plan["trip_id"], "vehicles": [rt["vehicle"] for rt in plan["routes"]]}


@app.get("/api/stops")
def stops():
    plan = active_plan()
    return {"stops": plan["stops"]}


@app.get("/api/status/{vehicle}")
def status(vehicle: int):
    plan = active_plan()
    return status_for(plan, vehicle, session(plan, vehicle))


@app.post("/api/location")
def location(loc: LocationIn):
    plan = active_plan()
    s = session(plan, loc.vehicle)
    pos = [loc.lat, loc.lon] if loc.manual else to_map(s, loc.lat, loc.lon)
    now = time.time()
    if loc.speed_mps is not None and loc.speed_mps >= 0:
        kmh = loc.speed_mps * 3.6
    elif s["last"]:
        kmh = dist_m(s["last"][0], pos) / max(now - s["last"][1], 0.5) * 3.6
    else:
        kmh = 0.0
    s["pos"], s["last"] = pos, (pos, now)
    ns = next_stop(plan, loc.vehicle)
    send(TOPIC_LOCATIONS, {"type": "location", "source": "manual" if loc.manual else "phone", "trip_id": plan["trip_id"],
                           "vehicle": loc.vehicle, "lat": round(pos[0], 6), "lon": round(pos[1], 6),
                           "speed_kmh": round(kmh, 1), "next_stop": ns,
                           "status": "moving" if ns else "done", "accuracy_m": loc.accuracy_m,
                           "sim_time": sim_time(s)}, key=loc.vehicle)
    return status_for(plan, loc.vehicle, s)


@app.post("/api/deliver")
def deliver(v: VehicleIn):
    """Sürücü kapıda 'Teslim edildi'ye bastı: rotadaki sıradaki durak tamamlanır."""
    plan = active_plan()
    s = session(plan, v.vehicle)
    ns = next_stop(plan, v.vehicle)
    if ns is None:
        raise HTTPException(status_code=400, detail="Bu aracın teslim edilecek durağı kalmadı.")
    d = dist_m(s["pos"], plan["stops"][ns - 1])
    if d > DELIVER_RADIUS_M:            # kurye kapıya varmadan paketi teslim edemez
        raise HTTPException(status_code=400, detail=f"Durak {ns}'e henüz varmadın ({d:.0f} m kaldı). "
                                                    f"Teslim için en fazla {DELIVER_RADIUS_M} m yakında olmalısın.")
    send(TOPIC_DELIVERIES, {"type": "delivery", "source": "phone", "trip_id": plan["trip_id"],
                            "vehicle": v.vehicle, "stop": ns, "sim_time": sim_time(s)}, key=v.vehicle)
    rds.sadd(f"delivered:{plan['trip_id']}", ns)    # sıradaki durak hemen doğru görünsün
    return {"delivered_stop": ns, **status_for(plan, v.vehicle, s)}


@app.post("/api/road-closed")
def road_closed(v: VehicleIn):
    """Sürücü önündeki yolun kapalı olduğunu bildirdi: kaza, güzergâhta aracın ~600 m önüne konur."""
    plan = active_plan()
    s = session(plan, v.vehicle)
    at = point_ahead(vehicle_path(plan, v.vehicle), s["pos"])
    event = {"type": "incident", "source": "phone", "trip_id": plan["trip_id"], "lat": round(at[0], 6),
             "lon": round(at[1], 6), "radius_m": 300, "sim_time": sim_time(s)}
    send(TOPIC_INCIDENTS, event, key=plan["trip_id"])
    return {"status": "published", "event": event}


@app.post("/api/road-open")
def road_open(v: VehicleIn):
    """Sürücü yolun tekrar açıldığını bildirdi: Routing en yakın kazayı kaldırır (1 km içinde)."""
    plan = active_plan()
    s = session(plan, v.vehicle)
    event = {"type": "incident_cleared", "source": "phone", "trip_id": plan["trip_id"],
             "lat": s["pos"][0], "lon": s["pos"][1], "sim_time": sim_time(s)}
    send(TOPIC_INCIDENTS, event, key=plan["trip_id"])
    return {"status": "published", "event": event}
