"""Telemetri servisini başlatır: Kafka'dan konumları okur, Redis + PostgreSQL'e yazar, haritaya canlı yayınlar.

Tarayıcıda: http://127.0.0.1:8001
"""
import uvicorn

if __name__ == "__main__":
    uvicorn.run("services.telemetry.main:app", host="127.0.0.1", port=8001, reload=True,
                reload_dirs=["services"])
