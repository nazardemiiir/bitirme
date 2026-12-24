"""Araç simülatörü: gerçek araçların yerine GPS konumu üretir ve Kafka'ya gönderir.

Akış:
  1. AI servisinden (/optimize-routes) rota planı alınır.
  2. Plan Kafka'daki 'route-plans' topic'ine yazılır.
  3. Araçlar sokak güzergâhı boyunca, XGBoost'un tahmin ettiği sürelerle ilerletilir;
     her adımda konum 'vehicle-locations' topic'ine, teslimatlar 'delivery-events'e yazılır.
  4. Kaza ya da yeni sipariş olursa Routing servisinin 'route-updates' topic'ine yazdığı
     yeni rotalar dinlenir; araçlar o anki konumlarından yeni rotaya geçer.

Gerçek sistemde bu dosyanın yerini araçlardaki GPS cihazları / şoför uygulaması alır.
"""
import argparse
import json
import math
import time
import uuid
from datetime import datetime, timedelta

import requests
from kafka import KafkaConsumer, KafkaProducer

from services.events import (KAFKA_BOOTSTRAP, TOPIC_DELIVERIES, TOPIC_INCIDENTS, TOPIC_LOCATIONS,
                             TOPIC_ORDERS, TOPIC_PLANS, TOPIC_ROUTE_UPDATES)

# Örnek senaryo: Manhattan'da 1 depo + 10 teslimat noktası (haritadaki "Örnek senaryo" ile aynı)
SAMPLE_DEPOT = [40.7505, -73.9934]
SAMPLE_STOPS = [[40.7580, -73.9855], [40.7614, -73.9776], [40.7484, -73.9857], [40.7411, -73.9897],
                [40.7308, -73.9973], [40.7794, -73.9632], [40.7681, -73.9819], [40.7527, -73.9772],
                [40.7226, -73.9988], [40.7736, -73.9566]]
# Demo için gün içinde gelen alım talepleri (--order-at): sırayla yakın, uzak, yakın
#   yakın olanlar rotaların hemen yanında → genelde bugün kabul edilir
#   uzak olan Washington Heights'ta → ek süre eşiği aşar, ertesi güne kalır
SAMPLE_NEW_ORDERS = [[40.7449, -73.9782], [40.8500, -73.9350], [40.7357, -73.9911]]
SAMPLE_DELIVERY_ORDER = [40.7590, -73.9700]   # --delivery-at: gün içi teslimat siparişi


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


def point_ahead(vehicles, sim_t, meters=600):
    """Hareket hâlindeki ilk aracın yaklaşık `meters` önündeki yol noktası (demo kazası için)."""
    for v in vehicles:
        for leg in v["legs"]:
            if leg.start <= sim_t < leg.end:
                frac = (sim_t - leg.start) / leg.minutes
                target = leg.cum[-1] * frac + meters
                if target <= leg.cum[-1] * 0.95:
                    return v["vehicle"], leg.position(target / leg.cum[-1])
                break
    return None, None


def sim_end(vehicles, skip=None):
    """Simülatörün sürdüğü araçların bitiş dakikası (telefondan sürülen araç beklenmez)."""
    return max((v["end"] for v in vehicles if v["vehicle"] != skip), default=0.0)


def apply_reroute(update, vehicles, points, departure, delivered, skip=None):
    """Routing servisinden gelen yeni rotaları araçlara uygular.

    Yeni rota, konumların alındığı simülasyon anından (update['sim_time']) başlar;
    böylece hesaplama süresince geçen zaman da hesaba katılmış olur.
    """
    t_r = (datetime.fromisoformat(update["sim_time"]) - departure).total_seconds() / 60
    if update.get("stops"):                      # yeni siparişler eklendiyse durak listesini güncelle
        points[:] = [points[0], *update["stops"]]
    by_id = {v["vehicle"]: v for v in vehicles}
    for rt in update["routes"]:
        if not rt.get("legs"):
            continue
        t, legs = t_r, []
        for lg in rt["legs"]:
            a = rt["start"] if lg["from_stop"] == -1 else points[lg["from_stop"]]
            b = points[lg["to_stop"]]
            leg = Leg(lg["to_stop"], lg["minutes"], lg.get("path") or [a, b], t)
            if leg.to in delivered:          # bu arada teslim edilmişse tekrar sayma
                leg.to = 0
            legs.append(leg)
            t = leg.end
        if rt["vehicle"] in by_id:
            by_id[rt["vehicle"]]["legs"], by_id[rt["vehicle"]]["end"] = legs, t
        else:
            vehicles.append({"vehicle": rt["vehicle"], "legs": legs, "end": t})
    return sim_end(vehicles, skip)


def main():
    ap = argparse.ArgumentParser(description="Araç GPS simülatörü (Kafka producer)")
    ap.add_argument("--vehicles", type=int, default=3)
    ap.add_argument("--departure", default="2016-04-12T14:00:00")  # kargo dağıtımı öğleden sonra
    ap.add_argument("--speed", type=float, default=60, help="60 = gerçek 1 saniye, simülasyonda 1 dakika")
    ap.add_argument("--tick", type=float, default=0.5, help="konum gönderme aralığı (gerçek saniye)")
    ap.add_argument("--ai", default="http://127.0.0.1:8000")
    ap.add_argument("--incident-at", type=float, default=None, metavar="DAKIKA",
                    help="demo: seferin bu dakikasında bir aracın önüne otomatik kaza ekler (ör. 8)")
    ap.add_argument("--order-at", type=float, nargs="*", default=[], metavar="DAKIKA",
                    help="demo: bu dakikalarda gün içi alım talebi gelir (ör. --order-at 5 15)")
    ap.add_argument("--driver-vehicle", type=int, default=None, metavar="ARAÇ",
                    help="bu aracı simülatör değil, telefondaki Sürücü sayfası (gerçek GPS) sürer")
    ap.add_argument("--delivery-at", type=float, default=None, metavar="DAKIKA",
                    help="demo: bu dakikada gün içi teslimat siparişi gelir (ertesi güne kalır)")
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

    # Routing servisinin yeni rotalarını dinle (her simülatör kendi grubunda, en son mesajdan başlar)
    updates = KafkaConsumer(TOPIC_ROUTE_UPDATES, bootstrap_servers=KAFKA_BOOTSTRAP,
                            group_id=f"simulator-{trip_id}", auto_offset_reset="latest")
    updates.poll(timeout_ms=1000)   # bağlantıyı ve partition atamasını şimdi yap

    send(TOPIC_PLANS, {
        "type": "plan", "trip_id": trip_id, "departure": args.departure,
        "depot": SAMPLE_DEPOT, "stops": SAMPLE_STOPS,
        "total_minutes": plan["total_minutes"], "longest_route_minutes": plan["longest_route_minutes"],
        "routes": [{"vehicle": r["vehicle"], "stop_order": r["stop_order"],
                    "duration_minutes": r["duration_minutes"], "path": r.get("path")} for r in plan["routes"]],
    }, key=trip_id)
    producer.flush()

    vehicles = build_vehicles(plan, points)
    dv = args.driver_vehicle
    end = sim_end(vehicles, dv)
    if dv is not None:
        # telefondaki sürücü başlayana kadar araç depoda bekliyor görünsün
        first = next((lg.to for v in vehicles if v["vehicle"] == dv for lg in v["legs"] if lg.to), None)
        send(TOPIC_LOCATIONS, {"type": "location", "trip_id": trip_id, "vehicle": dv, "lat": SAMPLE_DEPOT[0],
                               "lon": SAMPLE_DEPOT[1], "speed_kmh": 0.0, "next_stop": first, "status": "waiting",
                               "sim_time": departure.isoformat(timespec="seconds")}, key=dv)
        print(f"   📱 Araç {dv} Sürücü sayfasından sürülecek (telefon GPS ya da 'Telefon yok' modu). Simülatör bu aracı hareket ettirmez.")
    print(f"2) Simülasyon başladı (×{args.speed:g}). Haritayı izle: http://127.0.0.1:8001")

    sim_t, sent, delivered = 0.0, 0, set()
    incident_sent = args.incident_at is None
    orders_due = sorted(args.order_at)
    delivery_sent = args.delivery_at is None
    while True:
        if not delivery_sent and sim_t >= args.delivery_at:
            delivery_sent = True
            now = departure + timedelta(minutes=sim_t)
            lat, lon = SAMPLE_DELIVERY_ORDER
            send(TOPIC_ORDERS, {"type": "order", "kind": "delivery", "trip_id": trip_id, "lat": lat, "lon": lon,
                                "sim_time": now.isoformat(timespec="seconds")}, key=trip_id)
            print(f"   {now:%H:%M}  🚚 Gün içi teslimat siparişi geldi → Kafka [new-orders]")
        while orders_due and sim_t >= orders_due[0]:
            orders_due.pop(0)
            n = len(args.order_at) - len(orders_due) - 1          # kaçıncı demo siparişi
            lat, lon = SAMPLE_NEW_ORDERS[n % len(SAMPLE_NEW_ORDERS)]
            now = departure + timedelta(minutes=sim_t)
            send(TOPIC_ORDERS, {"type": "order", "kind": "pickup", "trip_id": trip_id, "lat": lat, "lon": lon,
                                "sim_time": now.isoformat(timespec="seconds")}, key=trip_id)
            print(f"   {now:%H:%M}  📦 Alım talebi geldi ({lat:.4f}, {lon:.4f}) → Kafka [new-orders]")
        if not incident_sent and sim_t >= args.incident_at:
            vid, pt = point_ahead(vehicles, sim_t)
            if pt:
                incident_sent = True
                now = departure + timedelta(minutes=sim_t)
                send(TOPIC_INCIDENTS, {"type": "incident", "trip_id": trip_id, "lat": round(pt[0], 6),
                                       "lon": round(pt[1], 6), "radius_m": 300,
                                       "sim_time": now.isoformat(timespec="seconds")}, key=trip_id)
                print(f"   {now:%H:%M}  ⚠ Demo kazası: araç {vid} önündeki yola kaza eklendi → Kafka [incidents]")
        for records in updates.poll(timeout_ms=0).values():
            for rec in records:
                upd = json.loads(rec.value)
                if upd.get("trip_id") == trip_id and upd.get("type") == "reroute":
                    end = apply_reroute(upd, vehicles, points, departure, delivered, dv)
                    why = {"order": f"kabul edilen alım, durak {upd.get('new_stop')}",
                           "cleared": "yol açıldı"}.get(upd.get("reason"),
                                                         f"kaza, {upd['blocked_road_segments']} yol kapalı")
                    print(f"   ↻ Yeni rotalar alındı ({why}); araçlar yeni güzergâha geçti")
        now = departure + timedelta(minutes=sim_t)
        for v in vehicles:
            if v["vehicle"] == dv:          # bu aracın konumu telefondan geliyor
                continue
            pos, speed, next_stop, status = v["legs"][-1].path[-1], 0.0, None, "done"
            for leg in v["legs"]:
                if sim_t >= leg.end:
                    if not leg.done:
                        leg.done = True
                        if leg.to != 0:
                            delivered.add(leg.to)
                            send(TOPIC_DELIVERIES, {"type": "delivery", "trip_id": trip_id, "vehicle": v["vehicle"],
                                                    "stop": leg.to, "sim_time": now.isoformat(timespec="seconds"),
                                                    "planned_minute": round(leg.end, 1)}, key=v["vehicle"])
                            what = "paket alındı (gün içi alım)" if leg.to > len(SAMPLE_STOPS) else "teslim edildi"
                            print(f"   {now:%H:%M}  Araç {v['vehicle']} → durak {leg.to} {what}")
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
    updates.close()
    print(f"3) Bitti: {sent} konum olayı Kafka'ya gönderildi.")


if __name__ == "__main__":
    main()
