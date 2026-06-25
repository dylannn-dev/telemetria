"""
Simulador de Telemetría IoT para Monitoreo de Ríos
===================================================
Reemplaza sensores físicos usando DataFrames con datos sintéticos
realistas basados en rangos publicados por organismos ambientales.

Cada "sensor" corre en un proceso paralelo separado y envía lecturas
a la API de ingesta vía HTTP POST.
"""

import os
import time
import json
import logging
import multiprocessing
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import requests

# ── Configuración ─────────────────────────────────────────────────────────────
API_URL       = os.getenv("API_URL", "http://localhost:8000/ingest")
SEND_INTERVAL = float(os.getenv("SEND_INTERVAL", "2"))
NUM_SENSORS   = int(os.getenv("NUM_SENSORS", "5"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [SIMULATOR-%(processName)s] %(message)s",
)
log = logging.getLogger(__name__)

# ── Parámetros base de cada sensor (ubicaciones ficticias en ríos chilenos) ──
SENSOR_PROFILES = [
    {"sensor_id": "RIO_MAIPO_S1",   "lat": -33.65, "lon": -70.80, "base_temp": 14.0},
    {"sensor_id": "RIO_BIOBIO_S2",  "lat": -37.46, "lon": -72.35, "base_temp": 11.5},
    {"sensor_id": "RIO_MAULE_S3",   "lat": -35.51, "lon": -71.68, "base_temp": 13.0},
    {"sensor_id": "RIO_ACONCAGUA_S4","lat":-32.85, "lon": -70.59, "base_temp": 10.5},
    {"sensor_id": "RIO_LAJA_S5",    "lat": -37.30, "lon": -72.70, "base_temp": 9.0},
]


def generate_baseline_dataframe(sensor_profile: dict, n_rows: int = 500) -> pd.DataFrame:
    """
    Genera un DataFrame con datos históricos sintéticos para un sensor.
    Simula variaciones diurnas, estacionales y eventos de contaminación.
    """
    rng = np.random.default_rng(seed=hash(sensor_profile["sensor_id"]) % 2**31)
    base_temp = sensor_profile["base_temp"]

    # Temperatura: variación diurna + ruido gaussiano
    temperatures = base_temp + 3 * np.sin(np.linspace(0, 4 * np.pi, n_rows)) + rng.normal(0, 0.5, n_rows)

    # pH: agua de río limpia 6.5–8.5, con anomalías ocasionales
    ph_base = rng.normal(7.4, 0.3, n_rows).clip(6.0, 9.0)
    # Inyectar eventos de acidez (simulan descarga industrial)
    contamination_idx = rng.choice(n_rows, size=int(n_rows * 0.03), replace=False)
    ph_base[contamination_idx] -= rng.uniform(1.0, 2.5, len(contamination_idx))
    ph_base = ph_base.clip(4.0, 9.5)

    # Turbidez: NTU (Nephelometric Turbidity Units), 1–200
    turbidity = np.abs(rng.exponential(scale=15, size=n_rows)).clip(1, 200)
    turbidity[contamination_idx] += rng.uniform(50, 150, len(contamination_idx))
    turbidity = turbidity.clip(0, 500)

    # Oxígeno disuelto: mg/L, 5–12 normal
    dissolved_o2 = rng.normal(8.5, 1.2, n_rows).clip(2.0, 14.0)
    dissolved_o2[contamination_idx] -= rng.uniform(2.0, 5.0, len(contamination_idx))
    dissolved_o2 = dissolved_o2.clip(0.5, 14.0)

    # Conductividad: µS/cm, indica mineralización
    conductivity = rng.normal(320, 80, n_rows).clip(50, 1500)
    conductivity[contamination_idx] += rng.uniform(200, 800, len(contamination_idx))

    df = pd.DataFrame({
        "temperature_c":   temperatures.round(2),
        "ph":              ph_base.round(3),
        "turbidity_ntu":   turbidity.round(2),
        "dissolved_o2_mgl":dissolved_o2.round(3),
        "conductivity_us":  conductivity.round(1),
    })
    return df


def sensor_worker(profile: dict):
    """
    Proceso paralelo para un sensor individual.
    Lee filas del DataFrame histórico de forma cíclica y las envía a la API.
    """
    sensor_id = profile["sensor_id"]
    log.info(f"Iniciando sensor {sensor_id}")

    df = generate_baseline_dataframe(profile)
    idx = 0

    while True:
        row = df.iloc[idx % len(df)]

        payload = {
            "sensor_id":        sensor_id,
            "latitude":         profile["lat"],
            "longitude":        profile["lon"],
            "timestamp":        datetime.now(timezone.utc).isoformat(),
            "temperature_c":    float(row["temperature_c"]),
            "ph":               float(row["ph"]),
            "turbidity_ntu":    float(row["turbidity_ntu"]),
            "dissolved_o2_mgl": float(row["dissolved_o2_mgl"]),
            "conductivity_us":  float(row["conductivity_us"]),
        }

        try:
            resp = requests.post(API_URL, json=payload, timeout=5)
            if resp.status_code == 200:
                log.info(f"{sensor_id} → enviado (idx={idx}) | T={payload['temperature_c']}°C pH={payload['ph']}")
            else:
                log.warning(f"{sensor_id} → error HTTP {resp.status_code}: {resp.text}")
        except requests.exceptions.RequestException as e:
            log.error(f"{sensor_id} → fallo de conexión: {e}")

        idx += 1
        time.sleep(SEND_INTERVAL)


def main():
    log.info(f"Lanzando {NUM_SENSORS} sensores simulados → {API_URL}")
    profiles = SENSOR_PROFILES[:NUM_SENSORS]

    processes = []
    for profile in profiles:
        p = multiprocessing.Process(
            target=sensor_worker,
            args=(profile,),
            name=profile["sensor_id"],
            daemon=True,
        )
        p.start()
        processes.append(p)
        time.sleep(0.5)  # escalonar arranques

    for p in processes:
        p.join()


if __name__ == "__main__":
    main()
