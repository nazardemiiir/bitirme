"""Tüm servisleri tek komutla başlatır (Docker'daki Kafka/PostgreSQL/Redis açık olmalı).

  AI servisi        http://127.0.0.1:8000   (süre tahmini, rota optimizasyonu)
  Telemetri servisi http://127.0.0.1:8001   (canlı filo takibi)
  Routing servisi   (Kafka'daki kaza / sipariş olaylarını dinler, yeniden rotalar)
  Sürücü servisi    https://<IP>:8443       (telefondan gerçek GPS; isteğe bağlı)

Sonra başka bir terminalde: python run_simulator.py --speed 20
Durdurmak için: Ctrl+C
"""
import subprocess
import sys
import time

# (ad, betik, zorunlu mu) — isteğe bağlı servis kapanırsa diğerleri çalışmaya devam eder
SERVICES = [("AI", "run_ai.py", True), ("Telemetri", "run_telemetry.py", True),
            ("Routing", "run_routing.py", True), ("Sürücü", "run_driver.py", False)]

if __name__ == "__main__":
    procs = []
    for name, script, required in SERVICES:
        print(f"▶ {name} servisi başlatılıyor ({script})")
        procs.append((name, required, subprocess.Popen([sys.executable, script])))
        time.sleep(2)
    print("\nHepsi açık. Canlı harita: http://127.0.0.1:8001  —  durdurmak için Ctrl+C\n")
    try:
        while True:
            dead = [name for name, required, p in procs if required and p.poll() is not None]
            if dead:
                print(f"\n⚠ {', '.join(dead)} servisi kapandı; hepsi durduruluyor.")
                break
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        for _, _, p in procs:
            p.terminate()
        print("Servisler durduruldu.")
