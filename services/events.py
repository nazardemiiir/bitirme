"""Kafka topic adları ve ortak bağlantı ayarları (tüm servisler buradan okur)."""
KAFKA_BOOTSTRAP = "localhost:9092"
POSTGRES_URL = "postgresql://rota:rota@localhost:5432/rota"
REDIS_HOST, REDIS_PORT = "localhost", 6379
AI_SERVICE_URL = "http://127.0.0.1:8000"

TOPIC_PLANS = "route-plans"            # yeni rota planı (sefer başlangıcı)
TOPIC_LOCATIONS = "vehicle-locations"  # araç GPS konumları (saniyede birkaç kez)
TOPIC_DELIVERIES = "delivery-events"   # teslimat tamamlandı olayları
TOPIC_INCIDENTS = "incidents"          # kaza / yol kapanması bildirimleri
TOPIC_ROUTE_UPDATES = "route-updates"  # Routing servisinin hesapladığı yeni rotalar
ALL_TOPICS = [TOPIC_PLANS, TOPIC_LOCATIONS, TOPIC_DELIVERIES, TOPIC_INCIDENTS, TOPIC_ROUTE_UPDATES]
