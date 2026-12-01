# Panduan Setup & Arsitektur Sistem — PID-2B (Stasiun Pompa Air)

Dokumen ini berisi arsitektur implementasi dan langkah-langkah menjalankan pipeline **Industrial Predictive Maintenance** secara lokal.

---

## Arsitektur & Alur Data

1. **Ingestion Layer:**
   `IoT Pump Simulator` -> `MQTT (Mosquitto)` -> `Kafka (pump.telemetry.raw)` -> `MongoDB Raw Lake (pid2b_raw.telemetry)`
2. **Speed Layer (Real-Time):**
   `Apache Spark Structured Streaming` menghitung tumbling window **1 menit** & **10 menit** serta deteksi dini anomali **Cavitation** dan **Dry-Run** ke MySQL (`stream_window_metrics` & `fact_alert`).
3. **Batch Layer & Data Quality Governance:**
   Script backfill 7 hari (`src/backfill_7d.py`) dan Batch ETL Pandas (`src/batch_etl.py`) membersihkan anomali data (duplikat, missing value, out-of-range, format inkonsisten, stuck sensor), mencatat log ke `dq_audit_log`, serta mengisi Star Schema MySQL (`fact_machine_hourly` & `fact_downtime_event`).
4. **Presentation Layer:**
   Dashboard interaktif Streamlit (`src/dashboard.py`) di `http://localhost:8501`.

---

## Struktur Direktori

- `docker-compose.yml` — Orkestrasi 8 container (MQTT, Kafka, MongoDB, MySQL, Spark, Simulator, Bridge, Writer).
- `requirements.txt` — Dependensi Python lokal (Streamlit, Pandas, PyMySQL, PySpark, Cryptography).
- `sql/init.sql` — DDL Star Schema MySQL (`pid2b_dw`) dan master data awal 5 unit pompa.
- `src/simulator.py`, `bridge.py`, `transport.py`, `writer.py` — Pipeline ingestion IoT ke Kafka & MongoDB.
- `src/spark_streaming.py` — Pemrosesan stream real-time 1m & 10m + alerting.
- `src/backfill_7d.py` — Generator data historis 7 hari + injeksi skenario downtime & anomali DQ.
- `src/batch_etl.py` — Batch ETL Pandas, pembersihan DQ, dan agregasi hourly.
- `src/dashboard.py` — Aplikasi dashboard monitoring Streamlit.

---

## Cara Menjalankan Proyek (Quick Start)

### Prasyarat
- **Docker Desktop** (pastikan sudah berjalan)
- **Python 3.10+** (untuk menjalankan dashboard Streamlit di laptop)
- **Git**

### 1. Clone / Pull Repository

    git clone https://github.com/mcbintang/PID-C-002.git
    cd PID-C-002
    git checkout main

### 2. Jalankan Seluruh Pipeline Docker

    docker compose up -d --build

Tunggu sekitar **20–30 detik** sampai seluruh container berstatus `running` dan Spark mulai menulis data ke MySQL.

### 3. Jalankan Backfill 7 Hari & Batch ETL Pandas
Perintah ini mengisi data historis 7 hari ke MongoDB, menjalankan pembersihan kualitas data, dan mengisi tabel fakta di MySQL:

    docker compose exec -T -e MONGO_URI=mongodb://mongodb:27017 -e MYSQL_HOST=mysql spark-streaming /bin/bash -c "pip install -q --no-cache-dir --target=/tmp/pydeps pymongo pandas pymysql cryptography && PYTHONPATH=/app:/tmp/pydeps python3 -m src.backfill_7d && PYTHONPATH=/app:/tmp/pydeps python3 -m src.batch_etl"

### 4. Buka Dashboard Monitoring (Streamlit)

    pip install -r requirements.txt
    streamlit run src/dashboard.py --server.headless true

Buka browser dan akses `http://localhost:8501`.

### 5. Menghentikan Service

    docker compose down