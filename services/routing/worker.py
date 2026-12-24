"""Routing Service: kaza ve yeni sipariş olaylarını dinler, filoyu yeniden rotalar.

  Kafka [incidents]  ──► kaza: kapalı yollarla yeniden rotala ───────────────────► Kafka [route-updates]
                     ──► yol açıldı: kazayı kaldır, rotaları normale döndür ─────► Kafka [route-updates]
  Kafka [new-orders] ──► dinamik sipariş kabulü:
        teslimat siparişi → paket depoda, araçlarda değil → ertesi gün ─────────► Kafka [order-decisions]
        alım talebi       → kesim saati? ek süre ≤ eşik? vardiya taşıyor mu?
                             ├─ evet: bugün, en uygun araca eklenir ──► [order-decisions] + [route-updates]
                             └─ hayır: ertesi gün ───────────────────► [order-decisions]

Yeni durak numarasını bu servis verir (tek yazar: numaralar çakışmaz).
Çalıştırma: python run_routing.py
"""
import json
import math
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta

import redis
import requests
from kafka import KafkaConsumer, KafkaProducer

from services.events import (AI_SERVICE_URL, KAFKA_BOOTSTRAP, MAX_EXTRA_MINUTES, ORDER_CUTOFF, REDIS_HOST,
                             REDIS_PORT, SHIFT_END, TOPIC_INCIDENTS, TOPIC_ORDER_DECISIONS, TOPIC_ORDERS,
                             TOPIC_ROUTE_UPDATES)


def all_stops(r: redis.Redis, plan: dict) -> list[list[float]]:
    """Plandaki duraklar + gün içinde kabul edilen alımlar (sırası = durak numarası)."""
    extra = [json.loads(x) for x in r.lrange(f"extra_stops:{plan['trip_id']}", 0, -1)]
    return plan["stops"] + extra


def owners(r: redis.Redis, plan: dict) -> dict[int, int]:
    """Hangi durağın paketi hangi araçta: sabah yüklenen plan + gün içinde kabul edilen alımlar."""
    own = {s: rt["vehicle"] for rt in plan["routes"] for s in rt.get("stop_order", []) if s > 0}
    own.update({int(k): int(v) for k, v in r.hgetall(f"owner:{plan['trip_id']}").items()})
    return own


def fleet_state(r: redis.Redis, plan: dict, stops: list):
    """Redis'teki anlık durum: araç konumları, her aracın kendi teslim edilmemiş durakları, simülasyon saati.

    Kargo kuralı: paket hangi araçtaysa durak o araçta kalır; yeniden rotalamada sadece sıra ve yol değişir.
    """
    trip = plan["trip_id"]
    delivered = {int(s) for s in r.smembers(f"delivered:{trip}")}
    own = owners(r, plan)
    vehicles, sim_time = [], None
    for route in plan["routes"]:
        v = r.hgetall(f"vehicle:{route['vehicle']}")
        if not v or v.get("trip_id") != trip:
            continue
        vehicles.append({"vehicle": route["vehicle"],
                         "position": {"lat": float(v["lat"]), "lon": float(v["lon"])}, "remaining": []})
        sim_time = max(sim_time or v["sim_time"], v["sim_time"])
    by_id = {v["vehicle"]: v for v in vehicles}
    remaining = []
    for s in range(1, len(stops) + 1):
        if s in delivered:
            continue
        if s in own and own[s] not in by_id:      # paketi taşıyan araç şu an takip edilmiyor: dokunma
            continue
        remaining.append(s)
        for v in ([by_id[own[s]]] if s in own else vehicles):   # sahibi belli değilse herkese açık
            v["remaining"].append(s)
    return vehicles, remaining, sim_time


def solve(plan, stops, vehicles, sim_time, incidents, open_stop=None):
    """AI servisinden, araçların şu anki konumundan başlayan yeni plan ister.

    Her araç sadece kendi paketlerinin duraklarına gider (keep_assignment). open_stop (yeni alım talebi)
    henüz kimsenin aracında olmadığı için herhangi bir araca verilebilir.
    """
    extra = [open_stop] if open_stop else []
    resp = requests.post(f"{AI_SERVICE_URL}/reroute", timeout=120, json={
        "depot": {"lat": plan["depot"][0], "lon": plan["depot"][1]},
        "stops": [{"lat": a, "lon": b} for a, b in stops],
        "vehicles": [{**v, "remaining": v["remaining"] + extra} for v in vehicles],
        "current_time": sim_time,
        "incidents": incidents,
        "time_limit_s": 2,
        "keep_assignment": True,
    })
    resp.raise_for_status()
    return resp.json()


def publish_reroute(r, producer, plan, result, vehicles, stops, remaining, sim_time, elapsed, reason,
                    incident=None, incident_count=0, new_stop=None):
    start = {v["vehicle"]: [v["position"]["lat"], v["position"]["lon"]] for v in vehicles}
    routes = [{"vehicle": rt["vehicle"], "start": start[rt["vehicle"]], "stop_order": rt["stop_order"],
               "duration_minutes": rt["duration_minutes"], "path": rt.get("path"), "legs": rt["legs"]}
              for rt in result["routes"]]
    update = {
        "type": "reroute", "reason": reason, "trip_id": plan["trip_id"], "sim_time": sim_time,
        "stops": stops, "new_stop": new_stop, "incident": incident, "incident_count": incident_count,
        "remaining_stops": remaining,
        "blocked_road_segments": result["blocked_road_segments"],
        "solve_seconds": result["solve_seconds"], "response_seconds": round(elapsed, 2),
        "total_minutes": result["total_minutes"], "routes": routes,
    }
    producer.send(TOPIC_ROUTE_UPDATES, value=json.dumps(update).encode("utf-8"), key=plan["trip_id"].encode())
    own = {str(s): rt["vehicle"] for rt in routes for s in rt["stop_order"] if s > 0}
    if own:
        r.hset(f"owner:{plan['trip_id']}", mapping=own)      # durak → aracı (paket artık o araçta)
    return routes


def handle_incident(event, plan, r, producer):
    trip = plan["trip_id"]
    incident = {"lat": event["lat"], "lon": event["lon"], "radius_m": event.get("radius_m", 300)}
    r.rpush(f"incidents:{trip}", json.dumps(incident))
    incidents = [json.loads(x) for x in r.lrange(f"incidents:{trip}", 0, -1)]
    stops = all_stops(r, plan)
    vehicles, remaining, sim_time = fleet_state(r, plan, stops)
    if not vehicles or not remaining:
        print("  Yolda araç ya da teslim edilecek durak yok; yeniden rotalamaya gerek yok.")
        return
    t0 = time.time()
    result = solve(plan, stops, vehicles, sim_time, incidents)
    publish_reroute(r, producer, plan, result, vehicles, stops, remaining, sim_time, time.time() - t0,
                    "incident", incident=incident, incident_count=len(incidents))
    producer.flush()
    print(f"  {sim_time[11:16]}  {result['blocked_road_segments']} yol parçası kapalı; "
          f"{len(remaining)} durak {time.time() - t0:.1f} sn'de yeniden rotalandı (her araç kendi paketleri)")


def dist_m(a, b):
    p = math.pi / 180
    h = (math.sin((b["lat"] - a["lat"]) * p / 2) ** 2 + math.cos(a["lat"] * p) * math.cos(b["lat"] * p)
         * math.sin((b["lon"] - a["lon"]) * p / 2) ** 2)
    return 12742000 * math.asin(math.sqrt(h))


def handle_cleared(event, plan, r, producer, max_m=1000):
    """Yol açıldı: bildirilen noktaya en yakın kazayı kaldırır ve rotaları yeniden hesaplar."""
    trip = plan["trip_id"]
    key = f"incidents:{trip}"
    raws = r.lrange(key, 0, -1)
    if not raws:
        print("  Kayıtlı kaza yok.")
        return
    best = min(raws, key=lambda x: dist_m(json.loads(x), event))
    incident = json.loads(best)
    d = dist_m(incident, event)
    if d > max_m:
        print(f"  En yakın kaza {d:.0f} m uzakta (> {max_m} m); kaldırılmadı.")
        return
    r.lrem(key, 1, best)
    incidents = [json.loads(x) for x in r.lrange(key, 0, -1)]
    producer.send(TOPIC_ROUTE_UPDATES, key=trip.encode(), value=json.dumps(
        {"type": "incident_removed", "trip_id": trip, "incident": incident, "sim_time": event.get("sim_time"),
         "incident_count": len(incidents)}).encode("utf-8"))
    stops = all_stops(r, plan)
    vehicles, remaining, sim_time = fleet_state(r, plan, stops)
    if vehicles and remaining:
        t0 = time.time()
        result = solve(plan, stops, vehicles, sim_time, incidents)
        publish_reroute(r, producer, plan, result, vehicles, stops, remaining, sim_time, time.time() - t0,
                        "cleared", incident=incident, incident_count=len(incidents))
    producer.flush()
    print(f"  Kaza kaldırıldı ({d:.0f} m uzaktaki); {len(incidents)} kaza kaldı, rotalar yeniden hesaplandı")


def handle_order(event, plan, r, producer):
    """Dinamik sipariş kabulü: bu siparişi bugün yapmaya değer mi?"""
    trip = plan["trip_id"]
    kind = event.get("kind", "pickup")
    stops = all_stops(r, plan)
    vehicles, remaining, sim_time = fleet_state(r, plan, stops)
    sim_time = sim_time or event.get("sim_time")
    decision = {"type": "order_decision", "trip_id": trip, "kind": kind, "lat": event["lat"],
                "lon": event["lon"], "sim_time": sim_time, "decision": "next_day", "reason": "",
                "extra_minutes": None, "vehicle": None, "stop": None, "finish_time": None}

    def finish(d):
        producer.send(TOPIC_ORDER_DECISIONS, value=json.dumps(d).encode("utf-8"), key=trip.encode())
        producer.flush()
        label = "BUGÜN" if d["decision"] == "today" else "ERTESİ GÜN"
        print(f"  {(sim_time or '')[11:16]}  {label}: {d['reason']}")

    # Kural 1: teslimat paketi depoda; dağıtımdaki araçlarda yok
    if kind == "delivery":
        decision["reason"] = "Teslimat paketi depoda, dağıtımdaki araçlarda değil"
        return finish(decision)
    # Kural 2: kesim saati
    if sim_time and sim_time[11:16] >= ORDER_CUTOFF:
        decision["reason"] = f"Kesim saati ({ORDER_CUTOFF}) geçti"
        return finish(decision)
    if not vehicles:
        decision["reason"] = "Yolda araç yok"
        return finish(decision)

    # Kural 3: ek süre ve vardiya — iki planı paralel çöz: alımsız (bugünkü) ve alımlı (aday)
    incidents = [json.loads(x) for x in r.lrange(f"incidents:{trip}", 0, -1)]
    cand_stops = stops + [[event["lat"], event["lon"]]]
    new_stop = len(cand_stops)
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=2) as pool:
        base_f = pool.submit(solve, plan, stops, vehicles, sim_time, incidents)
        cand_f = pool.submit(solve, plan, cand_stops, vehicles, sim_time, incidents, new_stop)
        base, cand = base_f.result(), cand_f.result()
    elapsed = time.time() - t0
    extra = max(0.0, round(cand["total_minutes"] - base["total_minutes"], 1))   # sezgisel çözümde küçük gürültü olabilir
    finish_at = datetime.fromisoformat(sim_time) + timedelta(minutes=cand["longest_route_minutes"])
    decision.update(extra_minutes=extra, finish_time=finish_at.isoformat(timespec="minutes"))

    if extra > MAX_EXTRA_MINUTES:
        decision["reason"] = f"Ek süre {extra} dk > eşik {MAX_EXTRA_MINUTES} dk"
        return finish(decision)
    if finish_at.strftime("%H:%M") > SHIFT_END:
        decision["reason"] = f"Vardiya taşar (son dönüş {finish_at:%H:%M} > {SHIFT_END})"
        return finish(decision)

    # Kabul: alımı kalıcı olarak ekle ve aday planı yayınla
    r.rpush(f"extra_stops:{trip}", json.dumps([event["lat"], event["lon"]]))
    routes = publish_reroute(r, producer, plan, cand, vehicles, cand_stops, remaining + [new_stop], sim_time,
                             elapsed, "order", incident_count=len(incidents), new_stop=new_stop)
    owner = next((rt["vehicle"] for rt in routes if new_stop in rt["stop_order"]), None)
    decision.update(decision="today", vehicle=owner, stop=new_stop,
                    reason=f"Ek süre {extra} dk ≤ {MAX_EXTRA_MINUTES} dk → araç {owner}, durak {new_stop}")
    finish(decision)


def handle_event(event: dict, r: redis.Redis, producer: KafkaProducer):
    raw = r.get("plan:latest")
    if not raw:
        print("  Aktif sefer yok, olay yok sayıldı.")
        return
    plan = json.loads(raw)
    if event.get("trip_id") != plan["trip_id"]:
        print("  Olay eski bir sefere ait, yok sayıldı.")
        return
    if event["type"] == "incident":
        handle_incident(event, plan, r, producer)
    elif event["type"] == "incident_cleared":
        handle_cleared(event, plan, r, producer)
    elif event["type"] == "order":
        handle_order(event, plan, r, producer)


def main():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    consumer = KafkaConsumer(TOPIC_INCIDENTS, TOPIC_ORDERS, bootstrap_servers=KAFKA_BOOTSTRAP,
                             group_id="routing-service", auto_offset_reset="latest")
    print(f"Routing servisi: Kafka [{TOPIC_INCIDENTS}, {TOPIC_ORDERS}] dinleniyor...")
    try:
        while True:
            for records in consumer.poll(timeout_ms=1000).values():
                for rec in records:
                    event = json.loads(rec.value)
                    if event.get("type") == "incident":
                        label = "Kaza bildirildi"
                    elif event.get("type") == "incident_cleared":
                        label = "Yol açıldı bildirimi"
                    else:
                        label = "Teslimat siparişi geldi" if event.get("kind") == "delivery" else "Alım talebi geldi"
                    print(f"{label}: ({event['lat']:.4f}, {event['lon']:.4f})")
                    try:
                        handle_event(event, r, producer)
                    except Exception as e:
                        print("  İşlem başarısız:", e)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
