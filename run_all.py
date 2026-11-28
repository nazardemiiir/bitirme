"""Tüm servisleri tek komutla başlatır (Docker'daki Kafka/PostgreSQL/Redis açık olmalı).

  AI servisi        http://127.0.0.1:8000   (süre tahmini, rota optimizasyonu)
  Telemetri servisi http://127.0.0.1:8001   (canlı filo takibi)
  Routing servisi   (Kafka'daki kazaları dinler, yeniden rotalar)

Sonra başka bir terminalde: python run_simulator.py --speed 60
Durdurmak için: Ctrl+C
"""
import subprocess
import sys
import time

SERVICES = [("AI", "run_ai.py"), ("Telemetri", "run_telemetry.py"), ("Routing", "run_routing.py")]

if __name__ == "__main__":
    procs = []
    for name, script in SERVICES:
        print(f"▶ {name} servisi başlatılıyor ({script})")
        procs.append(subprocess.Popen([sys.executable, script]))
        time.sleep(2)
    print("\nHepsi açık. Canlı harita: http://127.0.0.1:8001  —  durdurmak için Ctrl+C\n")
    try:
        while all(p.poll() is None for p in procs):
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        for p in procs:
            p.terminate()
        print("Servisler durduruldu.")
