"""Araç simülatörü: gerçek araçların yerine GPS konumu üretir ve Kafka'ya gönderir.

Akış:
  1. AI servisinden (/optimize-routes) rota planı alınır.
  2. Plan Kafka'daki 'route-plans' topic'ine yazılır.
  3. Araçlar sokak güzergâhı boyunca, XGBoost'un tahmin ettiği sürelerle ilerletilir;
     her adımda konum 'vehicle-locations' topic'ine, teslimatlar 'delivery-events'e yazılır.

Gerçek sistemde bu dosyanın yerini araçlardaki GPS cihazları / şoför uygulaması alır.
"""
import argparse
import json
import math
import time
import uuid
from datetime import datetime, timedelta

import requests
from kafka import KafkaProducer

from services.events import KAFKA_BOOTSTRAP, TOPIC_DELIVERIES, TOPIC_LOCATIONS, TOPIC_PLANS

# Örnek senaryo: Manhattan'da 1 depo + 10 teslimat noktası (haritadaki "Örnek senaryo" ile aynı)
SAMPLE_DEPOT = [40.7505, -73.9934]
SAMPLE_STOPS = [[40.7580, -73.9855], [40.7614, -73.9776], [40.7484, -73.9857], [40.7411, -73.9897],
                [40.7308, -73.9973], [40.7794, -73.9632], [40.7681, -73.9819], [40.7527, -73.9772],
                [40.7226, -73.9988], [40.7736, -73.9566]]


def dist_m(a, b):
    p = math.pi / 180
    h = (math.sin((b[0] - a[0]) * p / 2) ** 2
         + math.cos(a[0] * p) * math.cos(b[0] * p) * math.sin((b[1] - a[1]) * p / 2) ** 2)
    return 12742000 * math.asin(math.sqrt(h))


class Leg:
    def __init__(self, to_stop, minutes, path, start):
        self.to = to_stop
        self.minutes = max(minutes, 0.1)
        self.path = path
        self.cum = [0.0]
        for a, b in zip(path, path[1:]):
            self.cum.append(self.cum[-1] + dist_m(a, b))
        self.start = start
        self.end = start + self.minutes
        self.done = False
        # bu bacaktaki ortalama hız (km/sa)
        self.speed_kmh = (self.cum[-1] / 1000) / (self.minutes / 60)

    def position(self, frac):
        target = self.cum[-1] * frac
        k = 1
        while k < len(self.cum) and self.cum[k] < target:
            k += 1
        if k >= len(self.cum):
            return self.path[-1]
        a, b = self.path[k - 1], self.path[k]
        seg = (self.cum[k] - self.cum[k - 1]) or 1
        f = (target - self.cum[k - 1]) / seg
        return [a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f]


def build_vehicles(plan, points):
    vehicles = []
    for r in plan["routes"]:
        if not r.get("legs"):
            continue
        t, legs = 0.0, []
        for lg in r["legs"]:
            path = lg.get("path") or [points[lg["from_stop"]], points[lg["to_stop"]]]
            leg = Leg(lg["to_stop"], lg["minutes"], path, t)
            legs.append(leg)
            t = leg.end
        vehicles.append({"vehicle": r["vehicle"], "legs": legs, "end": t})
    return vehicles


def main():
    ap = argparse.ArgumentParser(description="Araç GPS simülatörü (Kafka producer)")
    ap.add_argument("--vehicles", type=int, default=3)
    ap.add_argument("--departure", default="2016-04-12T17:30:00")
    ap.add_argument("--speed", type=float, default=60, help="60 = gerçek 1 saniye, simülasyonda 1 dakika")
    ap.add_argument("--tick", type=float, default=0.5, help="konum gönderme aralığı (gerçek saniye)")
    ap.add_argument("--ai", default="http://127.0.0.1:8000")
    args = ap.parse_args()

    print("1) AI servisinden rota planı isteniyor...")
    body = {
        "depot": {"lat": SAMPLE_DEPOT[0], "lon": SAMPLE_DEPOT[1]},
        "stops": [{"lat": a, "lon": b} for a, b in SAMPLE_STOPS],
        "num_vehicles": args.vehicles,
        "departure_time": args.departure,
        "time_limit_s": 3,
    }
    resp = requests.post(f"{args.ai}/optimize-routes", json=body, timeout=120)
    resp.raise_for_status()
    plan = resp.json()
    points = [SAMPLE_DEPOT, *SAMPLE_STOPS]
    trip_id = datetime.now().strftime("T%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:4]
    departure = datetime.fromisoformat(args.departure)
    print(f"   Plan hazır: {len(plan['routes'])} araç, toplam {plan['total_minutes']} dk (sefer {trip_id})")

    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP, linger_ms=20)

    def send(topic, event, key=None):
        producer.send(topic, value=json.dumps(event).encode("utf-8"),
                      key=str(key).encode() if key is not None else None)

    send(TOPIC_PLANS, {
        "type": "plan", "trip_id": trip_id, "departure": args.departure,
        "depot": SAMPLE_DEPOT, "stops": SAMPLE_STOPS,
        "total_minutes": plan["total_minutes"], "longest_route_minutes": plan["longest_route_minutes"],
        "routes": [{"vehicle": r["vehicle"], "stop_order": r["stop_order"],
                    "duration_minutes": r["duration_minutes"], "path": r.get("path")} for r in plan["routes"]],
    }, key=trip_id)
    producer.flush()

    vehicles = build_vehicles(plan, points)
    end = max(v["end"] for v in vehicles)
    print(f"2) Simülasyon başladı (×{args.speed:g}). Haritayı izle: http://127.0.0.1:8001")

    sim_t, sent = 0.0, 0
    while True:
        now = departure + timedelta(minutes=sim_t)
        for v in vehicles:
            pos, speed, next_stop, status = v["legs"][-1].path[-1], 0.0, None, "done"
            for leg in v["legs"]:
                if sim_t >= leg.end:
                    if not leg.done:
                        leg.done = True
                        if leg.to != 0:
                            send(TOPIC_DELIVERIES, {"type": "delivery", "trip_id": trip_id, "vehicle": v["vehicle"],
                                                    "stop": leg.to, "sim_time": now.isoformat(timespec="seconds"),
                                                    "planned_minute": round(leg.end, 1)}, key=v["vehicle"])
                            print(f"   {now:%H:%M}  Araç {v['vehicle']} → durak {leg.to} teslim edildi")
                    continue
                frac = max(0.0, (sim_t - leg.start) / leg.minutes)
                pos, speed, status = leg.position(frac), leg.speed_kmh, "moving"
                next_stop = leg.to
                break
            send(TOPIC_LOCATIONS, {"type": "location", "trip_id": trip_id, "vehicle": v["vehicle"],
                                   "lat": round(pos[0], 6), "lon": round(pos[1], 6),
                                   "speed_kmh": round(speed, 1), "next_stop": next_stop, "status": status,
                                   "sim_time": now.isoformat(timespec="seconds")}, key=v["vehicle"])
            sent += 1
        if sim_t >= end:
            break
        time.sleep(args.tick)
        sim_t = min(end, sim_t + args.tick * args.speed / 60)

    producer.flush()
    producer.close()
    print(f"3) Bitti: {sent} konum olayı Kafka'ya gönderildi.")


if __name__ == "__main__":
    main()
