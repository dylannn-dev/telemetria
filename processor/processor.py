"""
Procesador Paralelo de Telemetría Ambiental
============================================
Lee archivos Parquet escritos por la API, aplica transformaciones y
cálculos analíticos usando Dask (procesamiento distribuido en columnas)
y multiprocessing de Python para tareas independientes por sensor.

Tareas por ciclo:
  1. Estadísticas descriptivas por sensor (Dask)
  2. Detección de anomalías con Z-score rolling (multiprocessing)
  3. Generación de resumen horario agregado (Dask)
  4. Escritura de resultados a Parquet procesado
"""

import os
import time
import logging
import multiprocessing
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

try:
    import dask.dataframe as dd
    DASK_AVAILABLE = True
except ImportError:
    DASK_AVAILABLE = False

# ── Configuración ─────────────────────────────────────────────────────────────
PARQUET_PATH     = Path(os.getenv("PARQUET_PATH", "/app/data/parquet"))
PROCESS_INTERVAL = int(os.getenv("PROCESS_INTERVAL", "10"))
NUM_WORKERS      = int(os.getenv("NUM_WORKERS", "4"))
PROCESSED_PATH   = PARQUET_PATH / "_processed"
PROCESSED_PATH.mkdir(parents=True, exist_ok=True)

SENSOR_COLS = ["temperature_c", "ph", "turbidity_ntu", "dissolved_o2_mgl", "conductivity_us"]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PROCESSOR] %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)


# ── Funciones de procesamiento (ejecutadas en workers) ────────────────────────

def compute_rolling_anomalies(args):
    """
    Worker de multiprocessing: calcula Z-score rolling para un sensor.
    Retorna filas marcadas como anomalía (|Z| > 2.5).
    """
    sensor_id, sensor_df = args
    result_rows = []

    for col in SENSOR_COLS:
        if col not in sensor_df.columns:
            continue
        series = sensor_df[col].dropna()
        if len(series) < 10:
            continue

        rolling_mean = series.rolling(window=20, min_periods=5).mean()
        rolling_std  = series.rolling(window=20, min_periods=5).std().replace(0, np.nan)
        z_scores     = (series - rolling_mean) / rolling_std

        anomaly_mask = z_scores.abs() > 2.5
        anomalies    = sensor_df.loc[anomaly_mask.index[anomaly_mask]]

        for _, row in anomalies.iterrows():
            result_rows.append({
                "sensor_id":    sensor_id,
                "timestamp":    row.get("timestamp"),
                "variable":     col,
                "value":        row[col],
                "z_score":      round(float(z_scores[row.name]), 3),
                "detected_at":  datetime.now(timezone.utc).isoformat(),
            })

    return result_rows


def compute_sensor_stats(sensor_df: pd.DataFrame, sensor_id: str) -> dict:
    """Estadísticas descriptivas rápidas para un sensor."""
    stats = {"sensor_id": sensor_id, "computed_at": datetime.now(timezone.utc).isoformat(),
             "n_readings": len(sensor_df)}
    for col in SENSOR_COLS:
        if col in sensor_df.columns:
            stats[f"{col}_mean"]   = round(float(sensor_df[col].mean()), 4)
            stats[f"{col}_std"]    = round(float(sensor_df[col].std()),  4)
            stats[f"{col}_min"]    = round(float(sensor_df[col].min()),  4)
            stats[f"{col}_max"]    = round(float(sensor_df[col].max()),  4)
            stats[f"{col}_p95"]    = round(float(sensor_df[col].quantile(0.95)), 4)
    return stats


def load_raw_parquet() -> pd.DataFrame:
    """Carga todos los archivos Parquet crudos disponibles."""
    parquet_files = [
        p for p in PARQUET_PATH.rglob("*.parquet")
        if "_processed" not in str(p)
    ]
    if not parquet_files:
        return pd.DataFrame()

    dfs = []
    for f in parquet_files:
        try:
            dfs.append(pd.read_parquet(f))
        except Exception as e:
            log.warning(f"No se pudo leer {f}: {e}")

    if not dfs:
        return pd.DataFrame()

    df = pd.concat(dfs, ignore_index=True)
    if "timestamp" in df.columns:
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    return df


def process_with_dask(df: pd.DataFrame) -> pd.DataFrame:
    """Usa Dask para cálculo agregado distribuido (resumen horario por sensor)."""
    if not DASK_AVAILABLE or df.empty:
        return pd.DataFrame()

    ddf = dd.from_pandas(df, npartitions=max(1, NUM_WORKERS))

    # Resumen por sensor (Dask groupby)
    agg = (
        ddf.groupby("sensor_id")[SENSOR_COLS]
        .agg(["mean", "std", "min", "max"])
        .compute()
    )
    agg.columns = ["_".join(c) for c in agg.columns]
    agg = agg.reset_index()
    agg["aggregated_at"] = datetime.now(timezone.utc).isoformat()
    return agg


def run_processing_cycle():
    """Ciclo completo de procesamiento paralelo."""
    log.info("── Iniciando ciclo de procesamiento ──")

    df = load_raw_parquet()
    if df.empty:
        log.info("Sin datos aún, esperando próximo ciclo…")
        return

    log.info(f"Cargadas {len(df)} lecturas de {df.get('sensor_id', pd.Series()).nunique()} sensores")

    # ── Tarea 1: Dask aggregate ──────────────────────────────────────────────
    agg_df = process_with_dask(df)
    if not agg_df.empty:
        out_path = PROCESSED_PATH / "aggregates.parquet"
        agg_df.to_parquet(out_path, index=False)
        log.info(f"Agregados guardados → {out_path} ({len(agg_df)} sensores)")

    # ── Tarea 2: Detección de anomalías en paralelo (multiprocessing) ────────
    sensor_groups = [
        (sid, grp.reset_index(drop=True))
        for sid, grp in df.groupby("sensor_id")
    ]

    with multiprocessing.Pool(processes=min(NUM_WORKERS, len(sensor_groups))) as pool:
        results = pool.map(compute_rolling_anomalies, sensor_groups)

    all_anomalies = [row for sublist in results for row in sublist]
    if all_anomalies:
        anom_df   = pd.DataFrame(all_anomalies)
        anom_path = PROCESSED_PATH / "anomalies.parquet"
        # Append si ya existe
        if anom_path.exists():
            existing = pd.read_parquet(anom_path)
            anom_df  = pd.concat([existing, anom_df], ignore_index=True).drop_duplicates()
        anom_df.to_parquet(anom_path, index=False)
        log.info(f"Anomalías detectadas: {len(all_anomalies)} → {anom_path}")

    # ── Tarea 3: Estadísticas descriptivas por sensor (pandas) ──────────────
    stats_list = []
    for sid, grp in df.groupby("sensor_id"):
        stats_list.append(compute_sensor_stats(grp, sid))

    if stats_list:
        stats_df   = pd.DataFrame(stats_list)
        stats_path = PROCESSED_PATH / "sensor_stats.parquet"
        stats_df.to_parquet(stats_path, index=False)
        log.info(f"Estadísticas de {len(stats_list)} sensores → {stats_path}")

    log.info("── Ciclo completado ──\n")


def main():
    log.info(f"Procesador arrancado | workers={NUM_WORKERS} | intervalo={PROCESS_INTERVAL}s")
    log.info(f"Parquet source: {PARQUET_PATH}")
    log.info(f"Parquet output: {PROCESSED_PATH}")

    while True:
        try:
            run_processing_cycle()
        except Exception as e:
            log.error(f"Error en ciclo de procesamiento: {e}", exc_info=True)
        time.sleep(PROCESS_INTERVAL)


if __name__ == "__main__":
    main()
