"""Kafka topic adları ve ortak bağlantı ayarları (tüm servisler buradan okur)."""
KAFKA_BOOTSTRAP = "localhost:9092"
POSTGRES_URL = "postgresql://rota:rota@localhost:5432/rota"
REDIS_HOST, REDIS_PORT = "localhost", 6379

TOPIC_PLANS = "route-plans"            # yeni rota planı (sefer başlangıcı)
TOPIC_LOCATIONS = "vehicle-locations"  # araç GPS konumları (saniyede birkaç kez)
TOPIC_DELIVERIES = "delivery-events"   # teslimat tamamlandı olayları
ALL_TOPICS = [TOPIC_PLANS, TOPIC_LOCATIONS, TOPIC_DELIVERIES]
