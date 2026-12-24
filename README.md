# Yapay Zekâ Destekli Gerçek Zamanlı Araç Rota Optimizasyonu Platformu

Bitirme projesi — Nazar Demir, Yazılım Mühendisliği

Teslimat filosundaki araçların rotalarını yapay zekâ ile planlayan ve trafik, kaza ya da yeni sipariş olduğunda rotaları gerçek zamanlı olarak yeniden hesaplayan platform.

## Nasıl çalışır?

1. **Süre tahmini:** NYC Taxi verisiyle eğitilen XGBoost modeli, iki nokta arasındaki yolculuk süresini tahmin eder.
2. **Rota optimizasyonu:** Google OR-Tools, bu sürelerle siparişleri araçlara dağıtır ve durak sırasını belirler.
3. **Gerçek zamanlı platform:** Araç konumları Kafka üzerinden işlenir ve canlı haritada gösterilir.

## İlk sonuçlar (1. hafta)

| Model | RMSLE | Ortalama hata |
|---|---|---|
| Taban çizgi (mesafe / hız) | 0,542 | 6,9 dk |
| Linear Regression | 0,518 | 5,8 dk |
| **XGBoost** | **0,296** | **2,7 dk** |

Rota demosu (3 araç, 10 teslimat): OR-Tools, en yakın komşu (greedy) yöntemine göre toplam süreyi %25 kısalttı.

## Kurulum ve çalıştırma

```
pip install -r requirements.txt
jupyter notebook 01_eda_ve_eta_modeli.ipynb   # modeli eğitir -> models/
python prepare_roadnet.py                     # Manhattan yol ağını indirir -> data/
python run_ai.py                              # http://127.0.0.1:8000 (harita), /docs (API)

docker compose up -d                          # Kafka, PostgreSQL, Redis (+ Kafka UI: http://localhost:8080)
python run_all.py                             # AI + Telemetri + Routing servisleri (canlı harita: http://127.0.0.1:8001)
python run_simulator.py --speed 60            # (ikinci terminal) araçları başlatır
python run_simulator.py --speed 20 --incident-at 8   # demo: 8. dakikada otomatik kaza
python run_simulator.py --speed 20 --order-at 5 15 25 --delivery-at 10   # demo: gün içi alım talepleri + 1 teslimat siparişi
```

Veri seti: [Kaggle – New York City Taxi Trip Duration](https://www.kaggle.com/c/nyc-taxi-trip-duration) (`train.zip`). Veri dosyası boyutu nedeniyle repoya eklenmemiştir.

## Proje yapısı

```
01_eda_ve_eta_modeli.ipynb   Veri analizi, model karşılaştırması, OR-Tools demosu
ml/features.py               Model özellikleri (notebook ile aynı)
ml/roadnet.py                OSM yol ağı, Dijkstra güzergâhı, kaza/kapalı yol desteği
services/ai/main.py          FastAPI AI servisi: /predict-eta, /optimize-routes, /reroute
services/ai/static/index.html  Leaflet canlı harita, simülasyon, kaza ekleme
services/simulator/sim.py    Araç GPS simülatörü (Kafka producer)
services/telemetry/main.py   Telemetri servisi: Kafka consumer → Redis + PostgreSQL + WebSocket
services/telemetry/static/live.html  Canlı filo takibi haritası
services/routing/worker.py   Routing servisi: kaza ve yeni sipariş olaylarını dinler, filoyu yeniden rotalar
services/driver/main.py      Sürücü giriş servisi: telefondan gerçek GPS, teslim ve yol bildirimlerini Kafka'ya yazar
services/events.py           Kafka topic adları ve bağlantı ayarları
run_all.py                   AI, Telemetri ve Routing servislerini birlikte başlatır
docker-compose.yml           Kafka, Kafka UI, PostgreSQL, Redis
infra_check.py               Altyapı bağlantı testi
prepare_roadnet.py           Yol ağını bir kez indirir
run_ai.py                    Servisi başlatır
requirements.txt             Python paketleri
```

## AI servisi

- `POST /predict-eta` — iki nokta arası süre tahmini (XGBoost)
- `POST /optimize-routes` — çok araçlı rota planı (OR-Tools) + greedy karşılaştırması, gerçek sokak güzergâhı
- `POST /reroute` — kaza sonrası araçların o anki konumundan yeniden rotalama

## Gerçek zamanlı veri akışı

```
Simülatör ──► Kafka ──► Telemetri servisi ──► Redis (son konum)
 (GPS)      topics:                       ├──► PostgreSQL (geçmiş, teslimatlar, seferler)
            route-plans                   └──► WebSocket ──► Canlı harita
            vehicle-locations
            delivery-events

Kaza / yeni sipariş:
       Harita ──► Kafka [incidents | new-orders] ──► Routing servisi ──► AI /reroute (OR-Tools, kapalı yollar)
                                               │
                                     Kafka [route-updates] ──► Simülatör (araçlar yeni rotaya geçer)
                                                           └─► Telemetri (PostgreSQL + harita)
```

**Kargo kuralı:** paket fiziksel olarak araçta olduğu için yeniden rotalamada her araç **sadece kendi paketlerini**
dağıtır; değişen yalnızca durak sırası ve sokak güzergâhıdır. OR-Tools'ta her durağa yalnızca paketi taşıyan
aracın gidebileceği kısıt eklenir (`/reroute` → `keep_assignment`). Atama sadece henüz hiçbir araçta olmayan
yeni alım taleplerinde serbesttir.

### Telefondan gerçek GPS (Sürücü sayfası)

Simülatörün yerine bir aracı **telefonun gerçek GPS'i** sürebilir. `run_all.py` sürücü servisini de açar
(ilk seferde `pip install cryptography` gerekir) ve telefonda açılacak adresi yazdırır:

```bash
python run_simulator.py --speed 5 --driver-vehicle 1    # araç 1'i telefon sürer
# telefonda (aynı Wi-Fi):  https://<bilgisayarın IP'si>:8443
```

- Telefon tarayıcıları GPS'i yalnızca HTTPS'te verir; servis kendi ücretsiz sertifikasını üretir
  (ilk açılışta "bağlantı gizli değil" uyarısı → Gelişmiş → devam et).
- Sayfadaki **✅ Teslim edildi**, **🚧 Yol kapalı**, **🟢 Yol açıldı** butonları Kafka'ya aynı formatta olay yazar;
  Telemetri, Routing ve harita mesajın simülatörden mi telefondan mı geldiğini bilmez.
- Plan New York'ta olduğu için demo modunda telefonun hareketi (mesafe ve yön) New York'taki araca uygulanır
  (`services/driver/main.py` → `DEMO_SHIFT`). Gerçek kurulumda koordinatlar olduğu gibi gönderilir.
- **Telefon yoksa:** sayfayı bilgisayarda `https://127.0.0.1:8443` adresinden aç, **🖱 Telefon yok** moduna geç ve
  haritada gitmek istediğin yere tıkla; araç oraya doğru sürülür (konum yine Sürücü servisi → Kafka yolundan gider).
- **🧭 Rotayı izle:** araç, sistemin hesapladığı sokak rotasını (mor çizgi) izleyerek sıradaki durağa gider;
  yol kapanınca yeni rotaya geçer. Mor çizgi yalnızca kalan yolu gösterir.
- **Teslim kontrolü:** "Teslim edildi" yalnızca kurye durağa 75 m'den yakınken kabul edilir (`DELIVER_RADIUS_M`).
- **🚧 Yol kapalı** kazayı aracın rotası üzerinde ~600 m önüne koyar ("önümdeki yol kapalı").
- Kazalar canlı haritada kaza işaretine tıklanıp **Yol açıldı** ile de kaldırılabilir; rotalar normale döner.

### Dinamik sipariş kabulü (kargo senaryosu)

Gün içinde gelen her sipariş için Routing servisi **bugün mü, ertesi gün mü** kararını verir
(kurallar `services/events.py` içinde ayarlanabilir):

| Sipariş | Kural | Karar |
|---|---|---|
| Teslimat siparişi | Paket depoda, dağıtımdaki araçlarda değil | Ertesi gün |
| Alım talebi | Kesim saatinden (16:00) sonra geldi | Ertesi gün |
| Alım talebi | OR-Tools ile alımlı/alımsız plan çözülür; ek süre > 10 dk | Ertesi gün |
| Alım talebi | Bir aracın depoya dönüşü vardiya sonunu (20:00) aşıyor | Ertesi gün |
| Alım talebi | Diğer durumlar | **Bugün**: en uygun araca eklenir, rotalar canlı güncellenir |

Kararlar Kafka `order-decisions` topic'ine yazılır, PostgreSQL `orders` tablosunda saklanır
(`/api/trips/{id}/orders`) ve canlı haritada gösterilir (ertesi güne kalanlar gri "Y" işaretiyle).

## Teknolojiler

Python, Pandas, Scikit-learn, XGBoost, Google OR-Tools, FastAPI, Apache Kafka, PostgreSQL, MongoDB, Redis, React, Leaflet.js
