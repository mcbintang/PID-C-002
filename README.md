# Proyek Akhir Pengolahan dan Integrasi Data — PID-C-002 (Topik 2B: Stasiun Pompa Air)

Pipeline data *end-to-end* untuk sistem siber-fisik **Industrial Predictive Maintenance — Varian B (Stasiun Pompa Air)** yang menggabungkan simulator Python (20 perangkat), MQTT, Bridge, Kafka, MongoDB (raw storage), Spark Structured Streaming, MySQL (master data & star schema data warehouse), Pandas Batch ETL + Data Quality, Apache Airflow (DAG terjadwal), dan Dashboard Flask yang seluruhnya berjalan lokal melalui Docker Compose.

## Arsitektur Core Stack

```text
Simulator Python (20 perangkat, ~1 msg/s/perangkat, injeksi data kotor terkontrol)
  └──MQTT──▶ Bridge ──▶ Kafka (pump.telemetry.raw) ──┬──▶ Spark Structured Streaming ──▶ MySQL (KPI 1m/10m & fact_alert)
                                                    │                                          │
                                                    ▼                                          ▼
                                             MongoDB (raw)                              Dashboard Flask
                                                    │                                 (http://localhost:5000)
                                                    ▼                                          ▲
  MySQL (master data: pompa, lokasi, sensor, ambang) ──▶ Airflow DAG terjadwal (@hourly)       │
                                                         ETL Pandas + DQ ──▶ Star Schema MySQL ┘
```

## Menjalankan Sistem dari Nol (Docker Compose)

### Prasyarat
- Docker Desktop / Docker Engine dengan Docker Compose v2
- Koneksi internet untuk pengunduhan image Docker dan konektor Spark-Kafka saat build pertama
- Python 3.10+ (opsional di host, hanya jika ingin menjalankan unit test lokal tanpa Docker)

### Langkah Menjalankan

1. Jalankan perintah dari root repositori, di folder yang berisi `docker-compose.yml`. Jika `.env` belum ada, buat dari `.env.example`.

   Windows PowerShell

   ```powershell
   if (-not (Test-Path -LiteralPath .env)) { Copy-Item -LiteralPath .env.example -Destination .env }
   ```

   macOS, Linux, atau Git Bash

   ```sh
   test -f .env || cp .env.example .env
   ```

> File `.env` diabaikan oleh `.gitignore` dan digunakan untuk konfigurasi aktual lokal. Jangan meng-commit `.env` atau kata sandi pribadi ke repositori Git.

2. Bangun image dan jalankan seluruh layanan *core stack* (MQTT, Kafka, MongoDB, MySQL, Bridge, Writer, Simulator, Spark Structured Streaming, inisialisasi backfill & ETL 7 hari, Airflow terjadwal, dan Dashboard Flask):

```sh
docker compose up --build -d
docker compose ps -a
```

3. Tunggu layanan berstatus `healthy` atau `running`. `warehouse-init` mengisi riwayat 7 hari di MongoDB, memuat star schema MySQL, lalu selesai dengan status `Exited (0)`. Spark mengunduh konektor Kafka saat volume dependensinya masih kosong. Pantau proses dari log.

```sh
docker compose logs --tail 20 warehouse-init spark-streaming dashboard
```

4. Akses antarmuka web:
   - **Dashboard Monitoring (Flask):** `http://localhost:5000` (health check: `http://localhost:5000/health`, JSON API: `http://localhost:5000/api/overview?days=7`)
   - **Apache Airflow Web UI:** `http://localhost:8080` (login memakai `AIRFLOW_ADMIN_USER` dan `AIRFLOW_ADMIN_PASSWORD` dari `.env`)

5. Verifikasi penjadwalan Airflow DAG (`pid2b_etl` aktif secara otomatis dengan jadwal `@hourly`, dan `pid2b_backfill_7d` tersedia untuk pemicuan manual yang idempoten):

```sh
docker compose exec -T airflow airflow dags list
```

6. Menghentikan seluruh layanan (volume bernama mempertahankan data):

```sh
docker compose down
```

Untuk membersihkan volume dan memulai ulang benar-benar dari nol:

```sh
docker compose down -v
```

## Persistensi Kafka dan Data Mentah

Volume `kafka_data` menyimpan log Kafka dan metadata KRaft agar pembuatan ulang kontainer mempertahankan topik, offset, dan posisi consumer. Dokumen MongoDB baru memakai identitas `topic:partition:offset:topic_id`. Pemrosesan ulang offset yang sama dalam satu generasi topik tetap idempoten, sedangkan pengiriman ulang di offset berbeda tetap menghasilkan dokumen mentah terpisah.

Setiap generasi topik memakai consumer group sendiri sehingga posisi lama tidak berlaku saat topik dibuat ulang. Writer membaca ulang log Kafka yang masih tersedia saat pertama beralih ke identitas ini. Dokumen lama bisa dipakai kembali jika payload persis sama dan waktu ingest cocok dengan record Kafka. Jika offset sudah dipakai oleh generasi topik lain, writer menyimpan payload baru sebagai dokumen tersendiri.

## Mengatur Injeksi Data Kotor

Secara bawaan, `.env.example` mengaktifkan tiga jenis data kotor terkontrol pada simulator live (`DIRTY_MISSING_PCT=2`, `DIRTY_OUT_OF_RANGE_PCT=1`, `DIRTY_FORMAT_PCT=2`) serta empat jenis + sensor macet pada backfill 7 hari (`BACKFILL_*_PCT`). Untuk mengubah persentase (0–100):

1. Sunting variabel pada file `.env` lokal.
2. Terapkan ulang tanpa menghapus data:

```sh
docker compose up -d simulator
```

Untuk menjalankan mode bersih (tanpa injeksi live), atur ketiga variabel `DIRTY_*_PCT=0` pada `.env`.

## Pengujian & Verifikasi

### 1. Unit Test Deterministik (Cepat, Standar Python)
Menguji skema simulator, konfigurasi & star schema, validasi pra-agregasi, pemisahan debit nol vs `null`, korelasi per pompa/sesi/siklus, deteksi dry-run `k=3`, kavitasi, ambang kritis, proteksi anomali fisik dari cleaning, serta rumus availability harian WIB (termasuk 8 detik `RUN` + 5 detik `unplanned DOWN`, transisi PUMP-04, *planned downtime*, *data gap*, penyebut nol, dan pemecahan lintas tengah malam `23.59.58–00.00.03` WIB):

```sh
python3 -m unittest discover -s tests -v
```

### 2. Verifikasi End-to-End Penuh (Docker Compose)
Menjalankan verifikasi Fase 1 (MQTT → Kafka → MongoDB) diikuti verifikasi pipeline penuh (Master data & star schema 7 hari, idempotensi ETL, Spark streaming & alert live, Airflow terjadwal, serta kecocokan data Dashboard Flask dengan MySQL):

```sh
sh scripts/verify.sh
```

## Struktur Repositori

```text
PID-C-002/
├── docker-compose.yml       # Orkestrasi seluruh layanan core stack + Flask
├── requirements.txt         # Dependensi Python aplikasi
├── .env.example             # Template konfigurasi & kredensial lokal
├── README.md                # Petunjuk menjalankan dari nol
├── laporan.md               # Laporan akhir (arsitektur, skema, DQ, temuan, AI)
├── slides.pdf               # Slide presentasi (disiapkan pada tahap final)
├── video-demo.(mp4|link)    # Video demo maks. 5 menit (disiapkan pada tahap final)
├── refleksi/                # Refleksi individu per anggota (NIM_Nama.md)
├── scripts/                 # Verifikasi Fase 1 & End-to-End pipeline penuh
├── tests/                   # Unit test deterministik
└── src/
    ├── Dockerfile           # Image Python (simulator, bridge, writer, Flask, ETL)
    ├── Dockerfile.spark     # Image Apache Spark Structured Streaming
    ├── Dockerfile.airflow   # Image Apache Airflow terjadwal
    ├── dags/                # Airflow DAG (pid2b_etl terjadwal & pid2b_backfill_7d)
    ├── sql/                 # DDL & seed master data + star schema MySQL
    ├── templates/ & static/ # Antarmuka web Dashboard Flask
    └── *.py                 # Simulator, bridge, writer, Spark, ETL, domain rules, Flask
```
