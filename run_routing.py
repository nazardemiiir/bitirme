"""Routing servisini başlatır: Kafka'daki kaza bildirimlerine göre filoyu yeniden rotalar."""
from services.routing.worker import main

if __name__ == "__main__":
    main()
