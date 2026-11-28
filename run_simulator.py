"""Araç simülatörünü başlatır. Önce AI servisi (run_ai.py) ve telemetri servisi (run_telemetry.py) açık olmalı.

Örnek: python run_simulator.py --vehicles 3 --speed 120
"""
from services.simulator.sim import main

if __name__ == "__main__":
    main()
