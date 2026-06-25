"""
API de Ingesta de Telemetría Ambiental
=======================================
Recibe lecturas de sensores IoT (reales o simulados), las valida con
Pydantic, las acumula en un buffer en memoria y las persiste en archivos
Parquet particionados por fecha y sensor_id.

Endpoints:
  POST /ingest          → recibe una lectura individual
  POST /ingest/batch    → recibe un lote de lecturas
  GET  /health          → health-check para Docker
  GET  /stats           → estadísticas del buffer actual
  GET  /readings        → últimas N lecturas (para dashboard)
  GET  /alerts          → alertas detectadas en tiempo real
"""

import os
import logging
import threading
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from fastapi import FastAPI, HTTPException, BackgroundTasks
from pydantic import BaseModel, Field, field_validator

# ── Configuración ─────────────────────────────────────────────────────────────
PARQUET_PATH   = Path(os.getenv("PARQUET_PATH", "/app/data/parquet"))
BUFFER_FLUSH   = int(os.getenv("BUFFER_FLUSH_SIZE", "20"))   # filas antes de flush
MAX_BUFFER     = int(os.getenv("MAX_BUFFER", "1000"))

PARQUET_PATH.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [API] %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)

# ── Umbrales de alerta (basados en norma NCh 1333 y literatura) ───────────────
THRESHOLDS = {
    "temperature_c":    {"min": 0.0,  "max": 28.0},
    "ph":               {"min": 6.5,  "max": 8.5},
    "turbidity_ntu":    {"min": 0.0,  "max": 100.0},
    "dissolved_o2_mgl": {"min": 5.0,  "max": 14.0},
    "conductivity_us":  {"min": 50.0, "max": 1000.0},
}

# ── Estado compartido (thread-safe con lock) ──────────────────────────────────
buffer: List[dict]     = []
recent: deque          = deque(maxlen=500)   # últimas lecturas para /readings
alerts: deque          = deque(maxlen=200)   # alertas recientes
buffer_lock            = threading.Lock()


# ── Modelos Pydantic ──────────────────────────────────────────────────────────
class SensorReading(BaseModel):
    sensor_id:        str   = Field(..., description="Identificador único del sensor")
    latitude:         float = Field(..., ge=-90,  le=90)
    longitude:        float = Field(..., ge=-180, le=180)
    timestamp:        str   = Field(..., description="ISO 8601 UTC")
    temperature_c:    float = Field(..., ge=-5,   le=50)
    ph:               float = Field(..., ge=0,    le=14)
    turbidity_ntu:    float = Field(..., ge=0,    le=1000)
    dissolved_o2_mgl: float = Field(..., ge=0,    le=20)
    conductivity_us:  float = Field(..., ge=0,    le=5000)

    @field_validator("timestamp")
    @classmethod
    def validate_timestamp(cls, v: str) -> str:
        try:
            datetime.fromisoformat(v.replace("Z", "+00:00"))
        except ValueError:
            raise ValueError("timestamp debe ser ISO 8601")
        return v


class BatchReading(BaseModel):
    readings: List[SensorReading]


class IngestResponse(BaseModel):
    status:    str
    sensor_id: str
    alerts:    List[str]
    buffered:  int


# ── Lógica de negocio ─────────────────────────────────────────────────────────
def detect_anomalies(reading: SensorReading) -> List[str]:
    """Detecta lecturas fuera de umbrales y retorna lista de alertas."""
    triggered = []
    for field, limits in THRESHOLDS.items():
        value = getattr(reading, field)
        if value < limits["min"] or value > limits["max"]:
            triggered.append(
                f"{field}={value:.3f} fuera de rango [{limits['min']}, {limits['max']}]"
            )
    return triggered


def flush_buffer_to_parquet():
    """Escribe el buffer acumulado a Parquet particionado por fecha y sensor."""
    global buffer
    with buffer_lock:
        if not buffer:
            return
        snapshot = buffer.copy()
        buffer = []

    df = pd.DataFrame(snapshot)
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
    df["date"]      = df["timestamp"].dt.date.astype(str)

    table = pa.Table.from_pandas(df, preserve_index=False)

    pq.write_to_dataset(
        table,
        root_path=str(PARQUET_PATH),
        partition_cols=["date", "sensor_id"],
        existing_data_behavior="overwrite_or_ignore",
    )
    log.info(f"Flush: {len(snapshot)} filas → Parquet ({PARQUET_PATH})")


def process_reading(reading: SensorReading) -> List[str]:
    """Valida, acumula en buffer y detecta anomalías para una lectura."""
    row = reading.model_dump()
    row["received_at"] = datetime.now(timezone.utc).isoformat()

    triggered = detect_anomalies(reading)
    row["has_alert"]  = len(triggered) > 0
    row["alert_msg"]  = "; ".join(triggered) if triggered else ""

    with buffer_lock:
        buffer.append(row)
        recent.append(row)
        current_size = len(buffer)

    if triggered:
        alert_entry = {
            "sensor_id": reading.sensor_id,
            "timestamp": reading.timestamp,
            "alerts":    triggered,
        }
        alerts.append(alert_entry)
        log.warning(f"ALERTA {reading.sensor_id}: {triggered}")

    if current_size >= BUFFER_FLUSH:
        threading.Thread(target=flush_buffer_to_parquet, daemon=True).start()

    return triggered


# ── Aplicación FastAPI ────────────────────────────────────────────────────────
app = FastAPI(
    title="Telemetría Ambiental — API de Ingesta",
    description="Recibe lecturas de sensores IoT de calidad del agua en ríos.",
    version="1.0.0",
)


@app.get("/health")
def health():
    return {"status": "ok", "parquet_path": str(PARQUET_PATH)}


@app.post("/ingest", response_model=IngestResponse)
def ingest_single(reading: SensorReading, background_tasks: BackgroundTasks):
    triggered = process_reading(reading)
    with buffer_lock:
        buf_size = len(buffer)
    return IngestResponse(
        status="accepted",
        sensor_id=reading.sensor_id,
        alerts=triggered,
        buffered=buf_size,
    )


@app.post("/ingest/batch")
def ingest_batch(batch: BatchReading, background_tasks: BackgroundTasks):
    results = []
    for reading in batch.readings:
        triggered = process_reading(reading)
        results.append({"sensor_id": reading.sensor_id, "alerts": triggered})
    with buffer_lock:
        buf_size = len(buffer)
    return {"status": "accepted", "count": len(results), "buffered": buf_size, "results": results}


@app.get("/stats")
def stats():
    with buffer_lock:
        buf_size = len(buffer)
    return {
        "buffer_pending":   buf_size,
        "recent_readings":  len(recent),
        "total_alerts":     len(alerts),
        "flush_threshold":  BUFFER_FLUSH,
        "parquet_path":     str(PARQUET_PATH),
    }


@app.get("/readings")
def get_readings(limit: int = 100, sensor_id: Optional[str] = None):
    data = list(recent)
    if sensor_id:
        data = [r for r in data if r["sensor_id"] == sensor_id]
    return {"count": len(data[-limit:]), "readings": data[-limit:]}


@app.get("/alerts")
def get_alerts(limit: int = 50):
    data = list(alerts)[-limit:]
    return {"count": len(data), "alerts": data}


@app.post("/flush")
def manual_flush():
    """Fuerza escritura del buffer a Parquet (útil para pruebas)."""
    flush_buffer_to_parquet()
    return {"status": "flushed"}
