"""Altyapı testi: Kafka, PostgreSQL ve Redis'e Python'dan bağlanılabiliyor mu?

Önce:  docker compose up -d
Sonra: python infra_check.py
"""
import json
import time

ok = True

# ---- Redis ----
try:
    import redis
    r = redis.Redis(host="localhost", port=6379, decode_responses=True)
    r.set("test:merhaba", "dünya")
    print("Redis      ✓  ", r.get("test:merhaba"))
except Exception as e:
    ok = False
    print("Redis      ✗  ", e)

# ---- PostgreSQL ----
try:
    import psycopg
    with psycopg.connect("postgresql://rota:rota@localhost:5432/rota") as conn:
        version = conn.execute("SELECT version()").fetchone()[0]
    print("PostgreSQL ✓  ", version.split(",")[0])
except Exception as e:
    ok = False
    print("PostgreSQL ✗  ", e)

# ---- Kafka: bir mesaj gönder, geri oku ----
try:
    from kafka import KafkaConsumer, KafkaProducer
    topic = "test-topic"
    producer = KafkaProducer(bootstrap_servers="localhost:9092",
                             value_serializer=lambda v: json.dumps(v).encode())
    sent = {"vehicle": 1, "lat": 40.7505, "lon": -73.9934, "ts": time.time()}
    producer.send(topic, sent).get(timeout=15)
    producer.flush()
    consumer = KafkaConsumer(topic, bootstrap_servers="localhost:9092",
                             auto_offset_reset="earliest", consumer_timeout_ms=10000,
                             value_deserializer=lambda b: json.loads(b))
    got = next(iter(consumer)).value
    consumer.close()
    print("Kafka      ✓  ", got)
except Exception as e:
    ok = False
    print("Kafka      ✗  ", repr(e))

print("\nHepsi çalışıyor!" if ok else "\nBazı servisler çalışmıyor; 'docker compose ps' ile kontrol et.")
