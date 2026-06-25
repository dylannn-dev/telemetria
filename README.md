# Arquitectura de Infraestructura para Monitoreo de Telemetría Ambiental
### Procesamiento paralelo y contenedores Docker — UTEM 2026

---

## Arquitectura del sistema

```
┌─────────────────────────────────────────────────────────────┐
│                     Docker Compose Network                   │
│                                                             │
│  ┌──────────────┐   HTTP POST    ┌──────────────────────┐  │
│  │  SIMULATOR   │──────────────▶│      FASTAPI          │  │
│  │              │  /ingest       │   (API de Ingesta)    │  │
│  │  5 procesos  │                │                      │  │
│  │  paralelos   │                │  • Validación Pydantic│  │
│  │  (DataFrame) │                │  • Buffer en memoria  │  │
│  └──────────────┘                │  • Detección alertas  │  │
│                                  │  • Flush → Parquet    │  │
│                                  └──────────┬───────────┘  │
│                                             │               │
│                                      Parquet Volume         │
│                                             │               │
│                        ┌───────────────────┼─────────────┐ │
│                        ▼                   ▼             │ │
│              ┌──────────────┐    ┌──────────────────┐   │ │
│              │  PROCESSOR   │    │    DASHBOARD     │   │ │
│              │              │    │   (Streamlit)    │   │ │
│              │  Dask +      │    │                  │   │ │
│              │  multiproc.  │    │  • Series tiempo │   │ │
│              │              │    │  • Mapa sensores │   │ │
│              │  → Parquet   │    │  • Alertas       │   │ │
│              │  _processed/ │    │  • Agregados     │   │ │
│              └──────────────┘    └──────────────────┘   │ │
│                                                          │ │
└─────────────────────────────────────────────────────────────┘
```

---

## Estructura del proyecto

```
telemetria/
├── docker-compose.yml
├── simulator/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── simulator.py          ← Genera datos (reemplaza sensores IoT)
├── api/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py               ← FastAPI: ingesta, validación, Parquet
├── processor/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── processor.py          ← Dask + multiprocessing
└── dashboard/
    ├── Dockerfile
    ├── requirements.txt
    └── dashboard.py          ← Streamlit: visualización
```

---

## Cómo ejecutar

### Requisitos previos
- Docker ≥ 24.0
- Docker Compose ≥ 2.20

### Levantar toda la infraestructura

```bash
# Clonar / copiar el proyecto
cd telemetria/

# Construir imágenes y levantar servicios
docker compose up --build

# En segundo plano
docker compose up --build -d
```

### Acceder a los servicios

| Servicio   | URL                        |
|------------|----------------------------|
| Dashboard  | http://localhost:8501      |
| API docs   | http://localhost:8000/docs |
| API health | http://localhost:8000/health |
| Lecturas   | http://localhost:8000/readings |
| Alertas    | http://localhost:8000/alerts |

### Escalar sensores simulados

```bash
# Aumentar a 10 sensores sin reconstruir
docker compose up -d --scale simulator=1
# O editar NUM_SENSORS en docker-compose.yml
```

### Ver logs por servicio

```bash
docker compose logs -f simulator    # Ver envíos de sensores
docker compose logs -f api          # Ver ingestas y flushes
docker compose logs -f processor    # Ver ciclos de procesamiento
docker compose logs -f dashboard    # Ver errores de UI
```

### Detener

```bash
docker compose down              # Detiene y elimina contenedores
docker compose down -v           # También elimina el volumen Parquet
```

---

## Variables de entorno configurables

### Simulator
| Variable        | Default | Descripción                    |
|-----------------|---------|--------------------------------|
| `NUM_SENSORS`   | 5       | Sensores simulados en paralelo |
| `SEND_INTERVAL` | 2       | Segundos entre envíos          |
| `API_URL`       | http://api:8000/ingest | Endpoint de ingesta |

### API
| Variable           | Default | Descripción                       |
|--------------------|---------|-----------------------------------|
| `BUFFER_FLUSH_SIZE`| 20      | Filas antes de flush a Parquet    |
| `MAX_BUFFER`       | 1000    | Tamaño máximo del buffer          |
| `PARQUET_PATH`     | /app/data/parquet | Directorio de salida   |

### Processor
| Variable           | Default | Descripción                         |
|--------------------|---------|-------------------------------------|
| `NUM_WORKERS`      | 4       | Workers paralelos (multiprocessing) |
| `PROCESS_INTERVAL` | 10      | Segundos entre ciclos               |

---

## Variables monitoreadas

| Variable           | Rango normal        | Evento crítico                |
|--------------------|---------------------|-------------------------------|
| Temperatura (°C)   | 0 – 28              | > 28 → anomalía térmica       |
| pH                 | 6.5 – 8.5           | < 6.5 → acidez / descarga     |
| Turbidez (NTU)     | 0 – 100             | > 100 → material suspendido   |
| Oxígeno disuelto   | 5 – 14 mg/L         | < 5 → hipoxia acuática        |
| Conductividad      | 50 – 1000 µS/cm     | > 1000 → contaminantes iónicos|

---

## Criterios de éxito del anteproyecto

| Criterio          | Implementación                                         |
|-------------------|--------------------------------------------------------|
| **Rendimiento**   | Buffer + flush asíncrono; Dask para agregados columnar |
| **Escalabilidad** | `NUM_SENSORS` env var; Docker Compose scale            |
| **Reproducibilidad** | Docker Compose con volúmenes nombrados              |
| **Resiliencia**   | `restart: on-failure`; healthchecks; `depends_on`     |
