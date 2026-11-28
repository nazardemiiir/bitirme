"""Routing Service: kaza bildirimlerini dinler ve filoyu yeniden rotalar.

  Kafka [incidents] ──► 1) Redis'ten araçların son konumu ve teslim edilmemiş duraklar
                        2) AI servisi /reroute (XGBoost süre tahmini + kapalı yollar + OR-Tools)
                        3) Kafka [route-updates] ──► simülatör (araçlar) ve telemetri (harita, veritabanı)

Çalıştırma: python run_routing.py
"""
import json
import time

import redis
import requests
from kafka import KafkaConsumer, KafkaProducer

from services.events import (AI_SERVICE_URL, KAFKA_BOOTSTRAP, REDIS_HOST, REDIS_PORT,
                             TOPIC_INCIDENTS, TOPIC_ROUTE_UPDATES)


def fleet_state(r: redis.Redis, plan: dict):
    """Redis'teki anlık durum: araç konumları, teslim edilmemiş duraklar, simülasyon saati."""
    trip = plan["trip_id"]
    delivered = {int(s) for s in r.smembers(f"delivered:{trip}")}
    remaining = [s for s in range(1, len(plan["stops"]) + 1) if s not in delivered]
    vehicles, sim_time = [], None
    for route in plan["routes"]:
        v = r.hgetall(f"vehicle:{route['vehicle']}")
        if not v or v.get("trip_id") != trip:
            continue
        vehicles.append({"vehicle": route["vehicle"],
                         "position": {"lat": float(v["lat"]), "lon": float(v["lon"])},
                         "remaining": remaining})   # kalan tüm duraklar araçlar arasında yeniden paylaştırılır
        sim_time = max(sim_time or v["sim_time"], v["sim_time"])
    return vehicles, remaining, sim_time


def handle_incident(event: dict, r: redis.Redis, producer: KafkaProducer):
    raw = r.get("plan:latest")
    if not raw:
        print("  Aktif sefer yok, kaza yok sayıldı.")
        return
    plan = json.loads(raw)
    if event.get("trip_id") != plan["trip_id"]:
        print("  Kaza eski bir sefere ait, yok sayıldı.")
        return
    trip = plan["trip_id"]
    r.rpush(f"incidents:{trip}", json.dumps({"lat": event["lat"], "lon": event["lon"],
                                              "radius_m": event.get("radius_m", 300)}))
    incidents = [json.loads(x) for x in r.lrange(f"incidents:{trip}", 0, -1)]

    vehicles, remaining, sim_time = fleet_state(r, plan)
    if not vehicles:
        print("  Konumu bilinen araç yok.")
        return
    if not remaining:
        print("  Tüm teslimatlar zaten yapılmış; yeniden rotalamaya gerek yok.")
        return

    t0 = time.time()
    resp = requests.post(f"{AI_SERVICE_URL}/reroute", timeout=120, json={
        "depot": {"lat": plan["depot"][0], "lon": plan["depot"][1]},
        "stops": [{"lat": a, "lon": b} for a, b in plan["stops"]],
        "vehicles": vehicles,
        "current_time": sim_time,
        "incidents": incidents,
        "time_limit_s": 2,
    })
    resp.raise_for_status()
    result = resp.json()
    elapsed = time.time() - t0

    start = {v["vehicle"]: [v["position"]["lat"], v["position"]["lon"]] for v in vehicles}
    update = {
        "type": "reroute", "trip_id": trip, "sim_time": sim_time,
        "incident": {"lat": event["lat"], "lon": event["lon"], "radius_m": event.get("radius_m", 300)},
        "incident_count": len(incidents),
        "remaining_stops": remaining,
        "blocked_road_segments": result["blocked_road_segments"],
        "solve_seconds": result["solve_seconds"],
        "response_seconds": round(elapsed, 2),
        "total_minutes": result["total_minutes"],
        "routes": [{"vehicle": rt["vehicle"], "start": start[rt["vehicle"]], "stop_order": rt["stop_order"],
                    "duration_minutes": rt["duration_minutes"], "path": rt.get("path"), "legs": rt["legs"]}
                   for rt in result["routes"]],
    }
    producer.send(TOPIC_ROUTE_UPDATES, value=json.dumps(update).encode("utf-8"), key=trip.encode())
    producer.flush()
    summary = " | ".join(f"Araç {rt['vehicle']}: {[s for s in rt['stop_order'] if s > 0]}" for rt in result["routes"])
    print(f"  {sim_time[11:16]}  {result['blocked_road_segments']} yol parçası kapalı, "
          f"{len(remaining)} durak yeniden dağıtıldı ({elapsed:.1f} sn) → {summary}")


def main():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    consumer = KafkaConsumer(TOPIC_INCIDENTS, bootstrap_servers=KAFKA_BOOTSTRAP,
                             group_id="routing-service", auto_offset_reset="latest")
    print(f"Routing servisi: Kafka [{TOPIC_INCIDENTS}] dinleniyor...")
    try:
        while True:
            for records in consumer.poll(timeout_ms=1000).values():
                for rec in records:
                    event = json.loads(rec.value)
                    print(f"Kaza bildirildi: ({event['lat']:.4f}, {event['lon']:.4f})")
                    try:
                        handle_incident(event, r, producer)
                    except Exception as e:
                        print("  Yeniden rotalama başarısız:", e)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
