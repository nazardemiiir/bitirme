"""Kafka topic adları ve ortak bağlantı ayarları (tüm servisler buradan okur)."""
KAFKA_BOOTSTRAP = "localhost:9092"
POSTGRES_URL = "postgresql://rota:rota@localhost:5432/rota"
REDIS_HOST, REDIS_PORT = "localhost", 6379
AI_SERVICE_URL = "http://127.0.0.1:8000"

TOPIC_PLANS = "route-plans"            # yeni rota planı (sefer başlangıcı)
TOPIC_LOCATIONS = "vehicle-locations"  # araç GPS konumları (saniyede birkaç kez)
TOPIC_DELIVERIES = "delivery-events"   # teslimat tamamlandı olayları
TOPIC_INCIDENTS = "incidents"          # kaza / yol kapanması bildirimleri
TOPIC_ORDERS = "new-orders"            # sefer sırasında gelen yeni siparişler (alım talebi / teslimat)
TOPIC_ORDER_DECISIONS = "order-decisions"  # siparişin bugün mü, yarın mı yapılacağı kararı
TOPIC_ROUTE_UPDATES = "route-updates"  # Routing servisinin hesapladığı yeni rotalar
ALL_TOPICS = [TOPIC_PLANS, TOPIC_LOCATIONS, TOPIC_DELIVERIES, TOPIC_INCIDENTS, TOPIC_ORDERS,
              TOPIC_ORDER_DECISIONS, TOPIC_ROUTE_UPDATES]

# ---- Dinamik sipariş kabulü kuralları (kargo senaryosu) ----
ORDER_CUTOFF = "16:00"      # bu saatten sonra gelen alım talepleri ertesi güne kalır
MAX_EXTRA_MINUTES = 10      # bir alımın filoya en fazla getirebileceği ek süre (dakika)
SHIFT_END = "20:00"         # hiçbir araç bu saatten sonra depoya dönmemeli
