# Laporan Proyek Akhir Pengolahan dan Integrasi Data
## Kelompok PID-C-002 — Topik 2B: Industrial Predictive Maintenance (Stasiun Pompa Air)

> **Status dokumen:** Kerangka lokal siap diisi angka dan tangkapan layar aktual dari sesi uji integrasi *end-to-end* final (Tiket 07).

### Identitas Kelompok & Pembagian Peran

| No | NIM | Nama | Peran Utama | Komponen yang Dimiliki | Tautan Commit / PR |
|---|---|---|---|---|---|
| 1 | `[NIM_1]` | `[Nama Anggota 1]` | Ingestion & Streaming | Simulator, MQTT, Kafka, Spark Structured Streaming | `[ISI_TAUTAN_COMMIT]` |
| 2 | `[NIM_2]` | `[Nama Anggota 2]` | Orchestration & Data Quality | Airflow DAG, ETL Pandas, Data Quality | `[ISI_TAUTAN_COMMIT]` |
| 3 | `[NIM_3]` | `[Nama Anggota 3]` | Storage & Warehouse | MongoDB, MySQL Master Data & Star Schema | `[ISI_TAUTAN_COMMIT]` |
| 4 | `[NIM_4]` | `[Nama Anggota 4]` | Dashboard & Integration | Dashboard Flask, Docker Compose, Verifikasi E2E | `[ISI_TAUTAN_COMMIT]` |

---

## 1. Diagram Arsitektur

```mermaid
flowchart LR
    SIM["Simulator Python\n(5 Pompa, 20 Perangkat,\n~1 msg/s/perangkat)"] -->|MQTT QoS 1| MQTT["Mosquitto\nMQTT Broker"]
    MQTT --> BRIDGE["MQTT-Kafka Bridge"]
    BRIDGE -->|pump.telemetry.raw| KAFKA["Apache Kafka"]
    KAFKA --> WRITER["Kafka-Mongo Writer"]
    WRITER --> MONGO["MongoDB\n(Raw Storage)"]
    KAFKA --> SPARK["Spark Structured Streaming\n(Window 1m & 10m + Alert per Siklus)"]
    MYSQL_M["MySQL Master Data\n(dim_machine, dim_sensor,\nmaster_thresholds)"] --> SPARK
    SPARK --> MYSQL_DW["MySQL Data Warehouse\n(Star Schema + Stream Metrics)"]
    MONGO --> AIRFLOW["Apache Airflow\n(DAG pid2b_etl @hourly)"]
    MYSQL_M --> AIRFLOW
    AIRFLOW -->|"ETL Pandas + DQ"| MYSQL_DW
    MYSQL_DW --> FLASK["Dashboard Flask\n(Real-Time & Historis WIB)"]
```

*Ringkasan alur data:* `[Lengkapi penjelasan singkat alur end-to-end serta cara pemisahan speed layer dan batch layer.]`

---

## 2. Daftar Perangkat dan Skema Pesan

Sistem memodelkan **5 pompa air** (`PUMP-01` s.d. `PUMP-05`) dengan total **20 perangkat sensor** (4 perangkat per pompa: 10 sensor tekanan hisap & buang, 5 flowmeter, dan 5 motor) yang tersebar pada lokasi ruang pompa pada tabel master `dim_machine` dan `dim_sensor`.

Contoh skema pesan JSON yang seragam pada jalur live dan backfill 7 hari:

```json
{
  "run_id": "<uuid-sesi>",
  "event_id": "<run_id>:PUMP-02-MOTOR:12",
  "tick_id": 12,
  "machine_id": "PUMP-02",
  "device_id": "PUMP-02-MOTOR",
  "device_type": "motor",
  "timestamp": "2026-12-03T06:12:00.000Z",
  "data": {
    "current_a": 6.52,
    "motor_temp_c": 49.8,
    "status": "RUN"
  }
}
```

---

## 3. Desain Data Warehouse (Star Schema)

Data warehouse berjalan pada **MySQL 8.0** (`pid2b_dw`) dengan **4 tabel dimensi** dan **4 tabel fakta** yang terhubung melalui Foreign Key:

- **Dimensi:**
  1. `dim_machine` (referensi pompa, lokasi, tipe, kapasitas rated, tanggal pasang & jadwal servis)
  2. `dim_sensor` (20 perangkat, lokasi, satuan, batas fisik `min_valid`–`max_valid`)
  3. `dim_time` (kunci waktu per jam UTC sekaligus atribut tanggal & jam **WIB / UTC+7**)
  4. `dim_failure_type` (`DRY_RUN`, `CAVITATION`, `CRITICAL_CURRENT`, `CRITICAL_TEMP`, `CRITICAL_PRESSURE`, `UNPLANNED_DOWN`)
- **Fakta:**
  1. `fact_machine_hourly` (FK: `dim_time`, `dim_machine`)
  2. `fact_machine_daily` — agregasi per pompa per tanggal kalender **WIB** (FK: `dim_time`, `dim_machine`)
  3. `fact_downtime_event` (FK: `dim_time`, `dim_machine`, `dim_failure_type`)
  4. `fact_alert` — mencatat `event_time` dan `detected_at` secara terpisah dengan kunci unik `episode_key` anti penghitungan ganda (FK: `dim_time`, `dim_machine`, `dim_sensor`, `dim_failure_type`)

---

## 4. Ringkasan Data Quality (Disisipkan vs. Tertangkap)

Pemeriksaan kualitas data dilakukan pada tingkat **pembacaan (sebelum agregasi)** dengan satuan penghitungan konsisten (`reading`) dan cakupan sesi yang sama (`scope_run_id`). Pembersihan data kotor tidak menimpa episode gangguan fisik valid (`dry-run`, `kavitasi`, `DOWN`), dan debit `0` yang valid dibedakan dari nilai hilang (`null`).

| Jenis Data Kotor | Cara Penanganan | Jumlah Disisipkan (`[SESI_UJI]`) | Jumlah Tertangkap (`[SESI_UJI]`) | Keterangan Selisih (bila ada) |
|---|---|---|---|---|
| Nilai hilang (`missing`/`null`) | Deteksi pra-agregasi, tidak dianggap 0, imputasi ffill/bfill non-fault | `[ISI_ANGKA_FINAL]` | `[ISI_ANGKA_FINAL]` | `[ISI_PENJELASAN]` |
| Nilai di luar rentang fisik (`out_of_range`) | Filter terhadap batas fisik `dim_sensor`/`master_thresholds` sebelum agregasi | `[ISI_ANGKA_FINAL]` | `[ISI_ANGKA_FINAL]` | `[ISI_PENJELASAN]` |
| Format tidak konsisten (`inconsistent_format`) | Normalisasi status (`running`/`Run`/`run ` → `RUN`, `stopped` → `DOWN`) | `[ISI_ANGKA_FINAL]` | `[ISI_ANGKA_FINAL]` | `[ISI_PENJELASAN]` |
| Pesan duplikat (`duplicate`) | Deduplikasi berbasis `event_id` sebelum agregasi | `[ISI_ANGKA_FINAL]` | `[ISI_ANGKA_FINAL]` | `[ISI_PENJELASAN]` |
| Sensor macet (`stuck_sensor`) | Deteksi debit identik ≥ 6 siklus saat `RUN` normal (melindungi dry-run & `DOWN`) | `[ISI_ANGKA_FINAL]` | `[ISI_ANGKA_FINAL]` | `[ISI_PENJELASAN]` |

---

## 5. Hasil Tantangan Signature (Topik 2B)

Seluruh ambang deteksi dibaca dari tabel master data `master_thresholds` MySQL:

1. **Deteksi Dry-Run (`DRY_RUN`):** Korelasi per siklus `(run_id, machine_id, tick_id)` dengan konfirmasi 3 siklus berturut-turut (`status = RUN`, `flow_m3h < 1.0`, `current_a < 15.0`) agar episode singkat di bawah 1 menit tetap terdeteksi tanpa *false positive* (ADR-0002).
   - *Bukti hasil uji:* `[ISI_WAKTU_KEJADIAN_DAN_WAKTU_DETEKSI_PUMP-02]`
2. **Deteksi Kavitasi (`CAVITATION`):** Tekanan hisap `< 0.50 bar` disertai simpangan baku debit `> 30.0 m3/jam` pada jendela siklus berurutan.
   - *Bukti hasil uji:* `[ISI_WAKTU_KEJADIAN_DAN_WAKTU_DETEKSI_PUMP-03]`
3. **Availability Harian per Pompa (WIB):** Dihitung dengan rumus `100 × total waktu RUN / (total waktu RUN + total unplanned DOWN)` dengan batas hari kalender WIB (UTC+7), memecah durasi lintas tengah malam secara proporsional, mengecualikan *planned downtime* dan *data gap*, serta menghasilkan `NULL`/`N/A` saat penyebut 0 (ADR-0001).
   - *Bukti hasil uji 7 hari:* `[ISI_TABEL_TREN_AVAILABILITY_DAN_PERINGKAT_POMPA]`

---

## 6. Tiga Temuan Berbasis Data

1. **Temuan 1 — `[Judul Temuan 1, mis. Pompa dengan Unplanned Downtime Tertinggi]`:**
   - *Bukti query warehouse:* `[ISI_ANGKA_AKTUAL_DARI_MYSQL]`
   - *Analisis & rekomendasi operasional:* `[ISI_ANALISIS]`
2. **Temuan 2 — `[Judul Temuan 2, mis. Korelasi Dry-Run terhadap Trip dan Penurunan Availability Harian]`:**
   - *Bukti query warehouse:* `[ISI_ANGKA_AKTUAL_DARI_MYSQL]`
   - *Analisis & rekomendasi operasional:* `[ISI_ANALISIS]`
3. **Temuan 3 — `[Judul Temuan 3, mis. Pola Kavitasi dan Dampaknya terhadap Kualitas Data / Peringkat Alert]`:**
   - *Bukti query warehouse:* `[ISI_ANGKA_AKTUAL_DARI_MYSQL]`
   - *Analisis & rekomendasi operasional:* `[ISI_ANALISIS]`

---

## 7. Pernyataan Penggunaan AI Generatif

Sesuai kebijakan mata kuliah, kelompok mengungkapkan penggunaan alat AI generatif berikut dalam pengerjaan proyek ini:

- **Alat yang digunakan:** `[ISI_NAMA_ALAT_AI_YANG_DIPAKAI]`
- **Bagian yang dibantu AI:** `[ISI_BAGIAN_YANG_DIBANTU, mis. perancangan pengujian unit, penyusunan template dokumentasi, debugging konfigurasi Docker Compose/SQL]`
- **Verifikasi & tanggung jawab kelompok:** Seluruh kode, skema, dan hasil pengujian telah diverifikasi secara lokal oleh anggota kelompok, dan setiap anggota memahami serta siap menjelaskan komponen yang menjadi tanggung jawabnya saat sesi tanya jawab.
