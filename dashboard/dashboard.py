"""
Dashboard de Telemetría Ambiental — Monitoreo de Ríos
======================================================
Visualiza en tiempo real las lecturas de sensores IoT (simulados),
alertas detectadas y resultados del procesamiento paralelo.

Fuentes de datos:
  - API REST (/readings, /alerts, /stats)
  - Archivos Parquet procesados (agregados, anomalías, estadísticas)
"""

import os
import time
import logging
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import requests
import streamlit as st

# ── Configuración ─────────────────────────────────────────────────────────────
API_URL      = os.getenv("API_URL", "http://localhost:8000")
PARQUET_PATH = Path(os.getenv("PARQUET_PATH", "/app/data/parquet"))
PROCESSED    = PARQUET_PATH / "_processed"
REFRESH_SEC  = 5

SENSOR_COLS  = ["temperature_c", "ph", "turbidity_ntu", "dissolved_o2_mgl", "conductivity_us"]
COL_LABELS   = {
    "temperature_c":    "Temperatura (°C)",
    "ph":               "pH",
    "turbidity_ntu":    "Turbidez (NTU)",
    "dissolved_o2_mgl": "Oxígeno Disuelto (mg/L)",
    "conductivity_us":  "Conductividad (µS/cm)",
}
THRESHOLDS   = {
    "temperature_c":    (0.0,  28.0),
    "ph":               (6.5,   8.5),
    "turbidity_ntu":    (0.0, 100.0),
    "dissolved_o2_mgl": (5.0,  14.0),
    "conductivity_us":  (50.0, 1000.0),
}

log = logging.getLogger(__name__)

# ── Helpers ───────────────────────────────────────────────────────────────────

def api_get(endpoint: str, default=None):
    try:
        r = requests.get(f"{API_URL}{endpoint}", timeout=3)
        return r.json() if r.ok else default
    except Exception:
        return default


def load_parquet(filename: str) -> pd.DataFrame:
    p = PROCESSED / filename
    if p.exists():
        try:
            return pd.read_parquet(p)
        except Exception:
            pass
    return pd.DataFrame()


def load_raw_readings() -> pd.DataFrame:
    files = [f for f in PARQUET_PATH.rglob("*.parquet") if "_processed" not in str(f)]
    if not files:
        return pd.DataFrame()
    dfs = []
    for f in files:
        try:
            dfs.append(pd.read_parquet(f))
        except Exception:
            pass
    if not dfs:
        return pd.DataFrame()
    df = pd.concat(dfs, ignore_index=True)
    if "timestamp" in df.columns:
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    return df.sort_values("timestamp") if "timestamp" in df.columns else df


def status_badge(value, col):
    lo, hi = THRESHOLDS.get(col, (-np.inf, np.inf))
    if lo <= value <= hi:
        return f"🟢 {value:.2f}"
    elif abs(value - lo) < (hi - lo) * 0.1 or abs(value - hi) < (hi - lo) * 0.1:
        return f"🟡 {value:.2f}"
    return f"🔴 {value:.2f}"


# ── Layout ────────────────────────────────────────────────────────────────────

st.set_page_config(
    page_title="Telemetría Ambiental — Ríos",
    page_icon="🌊",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.title("🌊 Telemetría Ambiental")
    st.caption("Monitoreo de calidad del agua en ríos")
    st.divider()

    auto_refresh = st.toggle("Auto-refresco", value=True)
    selected_col = st.selectbox(
        "Variable principal",
        options=SENSOR_COLS,
        format_func=lambda x: COL_LABELS[x],
        index=0,
    )
    n_readings = st.slider("Últimas lecturas", 50, 500, 200, step=50)
    st.divider()

    # Estado API
    stats = api_get("/stats", {})
    api_ok = stats.get("buffer_pending") is not None
    st.metric("Estado API", "✅ Online" if api_ok else "❌ Offline")
    if api_ok:
        st.metric("En buffer",    stats.get("buffer_pending", "—"))
        st.metric("Lecturas rec.", stats.get("recent_readings", "—"))
        st.metric("Alertas tot.", stats.get("total_alerts",    "—"))

    if st.button("⚡ Flush manual"):
        try:
            requests.post(f"{API_URL}/flush", timeout=3)
            st.success("Buffer enviado a Parquet")
        except Exception:
            st.error("No se pudo conectar a la API")

# ── Datos ─────────────────────────────────────────────────────────────────────
readings_json = api_get(f"/readings?limit={n_readings}", {})
live_df = pd.DataFrame(readings_json.get("readings", []))
if not live_df.empty and "timestamp" in live_df.columns:
    live_df["timestamp"] = pd.to_datetime(live_df["timestamp"], utc=True, errors="coerce")

raw_df      = load_raw_readings()
agg_df      = load_parquet("aggregates.parquet")
anom_df     = load_parquet("anomalies.parquet")
stats_df    = load_parquet("sensor_stats.parquet")

alerts_json = api_get(f"/alerts?limit=20", {})
alert_list  = alerts_json.get("alerts", [])

# ── Header ────────────────────────────────────────────────────────────────────
st.title("🌊 Monitor de Calidad del Agua — Ríos")
st.caption(f"Última actualización: {datetime.now(timezone.utc).strftime('%H:%M:%S UTC')}")

# ── KPIs ──────────────────────────────────────────────────────────────────────
col1, col2, col3, col4, col5 = st.columns(5)
if not live_df.empty:
    for col_w, var in zip([col1, col2, col3, col4, col5], SENSOR_COLS):
        if var in live_df.columns:
            val = live_df[var].iloc[-1]
            lo, hi = THRESHOLDS[var]
            delta_color = "normal" if lo <= val <= hi else "inverse"
            col_w.metric(
                label=COL_LABELS[var],
                value=f"{val:.2f}",
                delta="OK" if lo <= val <= hi else "⚠ ALERTA",
                delta_color=delta_color,
            )
else:
    st.info("Esperando datos de sensores…")

st.divider()

# ── Tabs ──────────────────────────────────────────────────────────────────────
tab1, tab2, tab3, tab4 = st.tabs(["📈 Tiempo Real", "🗺️ Sensores", "⚠️ Alertas", "📊 Procesado"])

# ── Tab 1: Series de tiempo ───────────────────────────────────────────────────
with tab1:
    if not live_df.empty and selected_col in live_df.columns:
        sensors = live_df["sensor_id"].unique().tolist() if "sensor_id" in live_df.columns else []
        selected_sensors = st.multiselect("Sensores", sensors, default=sensors)
        plot_df = live_df[live_df["sensor_id"].isin(selected_sensors)] if selected_sensors else live_df

        fig = px.line(
            plot_df,
            x="timestamp",
            y=selected_col,
            color="sensor_id" if "sensor_id" in plot_df.columns else None,
            title=f"{COL_LABELS[selected_col]} — últimas {n_readings} lecturas",
            labels={"timestamp": "Tiempo", selected_col: COL_LABELS[selected_col]},
            template="plotly_dark",
        )
        lo, hi = THRESHOLDS[selected_col]
        fig.add_hline(y=hi, line_dash="dash", line_color="red",   annotation_text=f"Máx ({hi})")
        fig.add_hline(y=lo, line_dash="dash", line_color="orange", annotation_text=f"Mín ({lo})")
        fig.update_layout(height=420)
        st.plotly_chart(fig, use_container_width=True)

        # Correlación entre variables
        if len([c for c in SENSOR_COLS if c in live_df.columns]) >= 2:
            st.subheader("Correlación entre variables")
            corr = live_df[SENSOR_COLS].corr()
            fig2 = px.imshow(
                corr,
                text_auto=".2f",
                color_continuous_scale="RdBu_r",
                title="Matriz de correlación",
                template="plotly_dark",
            )
            fig2.update_layout(height=350)
            st.plotly_chart(fig2, use_container_width=True)
    else:
        st.info("Sin lecturas en tiempo real aún. Verifica que el simulador esté corriendo.")

# ── Tab 2: Mapa de sensores ───────────────────────────────────────────────────
with tab2:
    if not live_df.empty and "latitude" in live_df.columns:
        latest = live_df.sort_values("timestamp").groupby("sensor_id").last().reset_index()
        latest["status"] = latest[selected_col].apply(
            lambda v: "Normal" if THRESHOLDS[selected_col][0] <= v <= THRESHOLDS[selected_col][1] else "Alerta"
        )
        fig3 = px.scatter_mapbox(
            latest,
            lat="latitude",
            lon="longitude",
            color="status",
            color_discrete_map={"Normal": "#22c55e", "Alerta": "#ef4444"},
            hover_name="sensor_id",
            hover_data={c: True for c in SENSOR_COLS if c in latest.columns},
            zoom=6,
            title="Ubicación y estado actual de sensores",
            mapbox_style="carto-darkmatter",
            template="plotly_dark",
        )
        fig3.update_layout(height=500)
        st.plotly_chart(fig3, use_container_width=True)

    if not stats_df.empty:
        st.subheader("Estadísticas por sensor")
        display_cols = ["sensor_id", "n_readings"] + [f"{c}_mean" for c in SENSOR_COLS if f"{c}_mean" in stats_df.columns]
        st.dataframe(stats_df[display_cols].round(3), use_container_width=True, hide_index=True)

# ── Tab 3: Alertas ────────────────────────────────────────────────────────────
with tab3:
    c1, c2 = st.columns([1, 2])
    with c1:
        st.metric("Alertas activas", len(alert_list))
    with c2:
        if alert_list:
            st.error(f"Última alerta: {alert_list[-1].get('sensor_id')} — {alert_list[-1].get('alerts', [])}")

    if alert_list:
        st.subheader("Historial de alertas recientes (API)")
        alert_rows = []
        for a in reversed(alert_list):
            for msg in a.get("alerts", []):
                alert_rows.append({
                    "Sensor":    a.get("sensor_id"),
                    "Timestamp": a.get("timestamp"),
                    "Alerta":    msg,
                })
        st.dataframe(pd.DataFrame(alert_rows), use_container_width=True, hide_index=True)

    if not anom_df.empty:
        st.subheader("Anomalías detectadas por procesador paralelo (Z-score)")
        fig4 = px.scatter(
            anom_df,
            x="timestamp",
            y="z_score",
            color="variable",
            symbol="sensor_id",
            hover_data=["sensor_id", "variable", "value", "z_score"],
            title="Anomalías por Z-score rolling (|Z| > 2.5)",
            template="plotly_dark",
        )
        fig4.add_hline(y=2.5,  line_dash="dot", line_color="orange")
        fig4.add_hline(y=-2.5, line_dash="dot", line_color="orange")
        fig4.update_layout(height=380)
        st.plotly_chart(fig4, use_container_width=True)
        st.dataframe(anom_df.tail(50), use_container_width=True, hide_index=True)

# ── Tab 4: Resultados procesados ──────────────────────────────────────────────
with tab4:
    if not agg_df.empty:
        st.subheader("Agregados por sensor (Dask)")
        mean_cols = [c for c in agg_df.columns if "_mean" in c]
        if mean_cols and "sensor_id" in agg_df.columns:
            fig5 = px.bar(
                agg_df.melt(id_vars="sensor_id", value_vars=mean_cols, var_name="variable", value_name="media"),
                x="sensor_id",
                y="media",
                color="variable",
                barmode="group",
                title="Media por variable y sensor",
                template="plotly_dark",
            )
            fig5.update_layout(height=380)
            st.plotly_chart(fig5, use_container_width=True)
        st.dataframe(agg_df.round(3), use_container_width=True, hide_index=True)
    else:
        st.info("Aún no hay datos procesados. El procesador escribe resultados cada ciclo.")

    st.subheader("Estructura de archivos Parquet")
    parquet_files = list(PARQUET_PATH.rglob("*.parquet"))
    if parquet_files:
        file_info = [{"Archivo": str(f.relative_to(PARQUET_PATH)), "Tamaño": f"{f.stat().st_size / 1024:.1f} KB"} for f in parquet_files]
        st.dataframe(pd.DataFrame(file_info), use_container_width=True, hide_index=True)

# ── Auto-refresco ─────────────────────────────────────────────────────────────
if auto_refresh:
    time.sleep(REFRESH_SEC)
    st.rerun()
