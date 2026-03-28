# 🎟️ Aurora Tickets — Data Lake & Analytics Platform

> Plataforma de Big Data en AWS para análisis de conversión, detección de bots y procesamiento de clickstream en tiempo real.

![AWS](https://img.shields.io/badge/AWS-Cloud-orange?logo=amazonaws)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-red?logo=apachespark)
![Python](https://img.shields.io/badge/Python-3.x-blue?logo=python)
![Metodología](https://img.shields.io/badge/Metodología-CRISP--DM-green)

---

## 🎯 Objetivo del Proyecto

Despliegue de una arquitectura Big Data en AWS orientada a resolver problemas de **conversión**, **latencia** y **tráfico anómalo (bots)** mediante:

- Ingesta de *clickstream* en tiempo real desde un servidor FastAPI
- Procesamiento distribuido con Apache Spark
- Almacenamiento en un Data Lake sobre Amazon S3 (formato Parquet)
- Observabilidad centralizada con Amazon CloudWatch

Este proyecto ha sido desarrollado siguiendo la metodología **CRISP-DM** para el módulo de Sistemas de Big Data.

---

## 📂 Estructura del Repositorio
```
aurora-tickets/
│
├── 📁 spark_jobs/            # Pipeline PySpark
│   ├── config.py             # Configuración global del pipeline
│   ├── check_actions.py      # Validación de acciones del clickstream
│   ├── job1_curated.py       # Limpieza Raw → Curated
│   └── job2_analytics.py     # Cálculo de KPIs y métricas
│
├── 📄 README.md
└── 📄 Memoria_Aurora_Tickets.pdf   # Documentación técnica CRISP-DM
```

---

## 🏗️ Arquitectura AWS

El clúster consta de **6 instancias EC2** con separación estricta de roles:

| Rol | Instancia | Cantidad |
|---|---|---|
| Spark Master | `t2.medium` | 1 |
| Spark Workers | `t2.micro` | 3 |
| Submit Node | `t2.micro` | 1 |
| Web Server (FastAPI) + CloudWatch Agent | `t2.micro` | 1 |

---

## 🚀 Guía de Reproducibilidad

### 1. Ejecutar el pipeline de datos (Spark)

Conéctate al **Submit Node** y lanza los jobs en orden:

**Job 1 — Curación (Raw → Curated):**
```bash
spark-submit --master spark://<IP_MASTER>:7077 spark_jobs/job1_curated.py
```

**Job 2 — Analítica (Curated → KPIs):**
```bash
spark-submit --master spark://<IP_MASTER>:7077 spark_jobs/job2_analytics.py
```

> 💡 Sustituye `<IP_MASTER>` por la IP privada de tu instancia Spark Master.

---

## 🛠️ Stack Tecnológico

| Capa | Tecnología |
|---|---|
| ☁️ Cloud Provider | Amazon Web Services (AWS Academy Learner Lab) |
| ⚡ Procesamiento | Apache Spark 3.5 (Standalone) |
| 🐍 Lenguaje | Python 3 — PySpark |
| 🗄️ Data Lake | Amazon S3 (Parquet, particionado) |
| 🗃️ Base de Datos | Amazon RDS (MySQL) |
| 📊 Observabilidad | Amazon CloudWatch (Logs Insights & Dashboards) |

---

## 📋 Metodología CRISP-DM

El proyecto sigue estrictamente las 6 fases de CRISP-DM:

1. **Business Understanding** — Definición de problemas de negocio y KPIs
2. **Data Understanding** — Exploración del clickstream y fuentes de datos
3. **Data Preparation** — Limpieza, normalización y particionado (Job 1)
4. **Modeling** — Cálculo de métricas y detección de anomalías (Job 2)
5. **Evaluation** — Validación de resultados contra criterios de negocio
6. **Deployment** — Despliegue en AWS y automatización del pipeline

---

## 👤 Autor

**Samuel Salcedo**  
Módulo de Sistemas de Big Data
