# Laporan Proyek Akhir Pemrosesan Dan Infrastruktur Data

## Kelompok PID-C-002
### Topik 2B — Industrial Predictive Maintenance: Stasiun Pompa Air

### Identitas Kelompok dan Pembagian Peran

| No | NIM | Nama | GitHub | Peran Utama | Komponen Pengerjaan |
|:--:|:---:|------|--------|-------------|---------------------|
| 1 | 255150307111051 | YANUAR RISKY PRATAMA | [@HiHug0](https://github.com/HiHug0) | Ingestion & Streaming | Simulator, MQTT, Kafka, Spark Structured Streaming, optimasi pengurangan beban memori, diagnosis dan debugging lintas komponen, desain UI dashboard, pelengkapan README.md, penyusunan laporan |
| 2 | 245150307111023 | LAZAWARDI HADYAN INDRA MUDIANTO | [@Lajaw17](https://github.com/Lajaw17) | Orchestration & Data Quality | Airflow DAG, ETL Pandas, Data Quality |
| 3 | 245150301111025 | MUHAMMAD CAHYO BINTANG | [@mcbintang](https://github.com/mcbintang) | Storage & Warehouse | MongoDB, MySQL Master Data, Star Schema |
| 4 | 245150300111039 | ADITYA RAHMAT ILLAHI | [@adityarahmatillahi](https://github.com/adityarahmatillahi) | Dashboard & Integration | Dashboard Flask, Docker Compose, Verifikasi E2E |

Pembagian peran di atas mengikuti saran pada ketentuan proyek. Dalam pelaksanaannya, tahap integrasi akhir lebih banyak ditangani oleh Yanuar Risky Pratama: menyatukan seluruh layanan, menelusuri masalah yang melibatkan lebih dari satu komponen, mengoptimalkan pemakaian memori agar sistem dapat berjalan di laptop dengan sumber daya terbatas, serta menyusun README dan laporan. Karena itu, komponen pengerjaannya mencakup lebih dari satu peran. Kontribusi setiap anggota dapat ditelusuri melalui riwayat commit pada repositori GitHub kelompok.

---

## 1. Pendahuluan

### 1.1 Latar Belakang

Stasiun pompa air membutuhkan pemantauan kondisi mesin secara berkelanjutan untuk menjaga kestabilan distribusi air dan mengurangi risiko kerusakan yang tidak terencana.

Gangguan seperti dry-run, kavitasi, arus motor berlebih, suhu motor tinggi, dan tekanan buang berlebih dapat mengganggu operasional pompa apabila tidak terdeteksi secara dini.

Proyek ini mengimplementasikan sistem pengolahan dan integrasi data end-to-end menggunakan data sintetis dari simulator Python untuk memantau kondisi lima pompa air secara real-time serta menganalisis riwayat operasional melalui data warehouse.

### 1.2 Tujuan

- Mengintegrasikan seluruh komponen core stack dalam satu pipeline data.
- Memantau tekanan, debit, arus, suhu, dan status operasional pompa.
- Mendeteksi dry-run, kavitasi, dan kondisi ambang kritis secara real-time.
- Menghitung availability harian setiap pompa.
- Mendeteksi, melaporkan, dan menangani data kotor.
- Menampilkan informasi real-time dan historis melalui dashboard.
- Menghasilkan sistem yang dapat dijalankan ulang secara lokal menggunakan Docker Compose.

---

## 2. Diagram Arsitektur

```mermaid
flowchart LR
    SIM["Simulator Python<br/>5 Pompa, 20 Perangkat"] -->|MQTT QoS 1| MQTT["Mosquitto MQTT Broker"]
    MQTT --> BRIDGE["MQTT-Kafka Bridge"]
    BRIDGE --> KAFKA["Apache Kafka"]
    KAFKA --> WRITER["Kafka-Mongo Writer"]
    WRITER --> MONGO["MongoDB Raw Storage"]
    KAFKA --> SPARK["Spark Structured Streaming"]
    MASTER["MySQL Master Data"] --> SPARK
    MASTER --> AIRFLOW["Apache Airflow"]
    SPARK -->|KPI dan Alert| DW["MySQL Data Warehouse"]
    BACKFILL["Simulator Backfill 7 Hari"] --> MONGO
    MONGO --> AIRFLOW
    AIRFLOW -->|ETL Pandas dan Data Quality| DW
    DW --> FLASK["Dashboard Flask"]
```

### 2.1 Komponen Sistem

| Komponen | Fungsi |
|---|---|
| Simulator Python | Menghasilkan telemetri 20 perangkat virtual dan menyisipkan data kotor secara terkontrol. |
| Mosquitto MQTT | Menerima pesan JSON dari simulator. |
| MQTT-Kafka Bridge | Meneruskan pesan MQTT menuju Kafka. |
| Apache Kafka | Menyalurkan data telemetri ke komponen streaming dan penyimpanan mentah. |
| MongoDB | Menyimpan data mentah sebelum proses ETL. |
| Spark Structured Streaming | Menghasilkan agregasi window 1 dan 10 menit serta mendeteksi kondisi abnormal. |
| MySQL Master Data | Menyimpan referensi perangkat, lokasi, batas fisik sensor, dan threshold. |
| Pandas | Melakukan pembersihan, transformasi, dan agregasi data historis. |
| Apache Airflow | Menjadwalkan ETL dan mengorkestrasi backfill serta validasi warehouse. |
| MySQL Data Warehouse | Menyimpan fakta, dimensi, alert, downtime, dan availability. |
| Flask | Menampilkan informasi real-time dan historis. |
| Docker Compose | Mengintegrasikan dan menjalankan seluruh layanan secara lokal. |

### 2.2 Alur Pengolahan Data

Pipeline dibagi menjadi dua jalur pengolahan:

**Stream processing (speed layer):**

Simulator menghasilkan pesan JSON melalui MQTT. Bridge meneruskan pesan menuju Kafka, kemudian Spark Structured Streaming melakukan validasi pembacaan, korelasi sensor, agregasi window, dan deteksi alert secara real-time. Hasil pengolahan disimpan pada MySQL dan ditampilkan melalui dashboard Flask.

**Batch processing (batch layer):**

Data mentah disimpan pada MongoDB melalui Kafka-Mongo Writer. Airflow menjalankan ETL Pandas secara terjadwal setiap jam untuk melakukan pemeriksaan kualitas data, transformasi, agregasi historis, dan pemuatan data warehouse.

Pada startup pertama, layanan warehouse-init menghasilkan data historis tujuh hari dan mengisi warehouse sehingga analisis historis dapat dilakukan tanpa menunggu tujuh hari secara langsung.

---

## 3. Daftar Perangkat dan Skema Pesan

### 3.1 Daftar Perangkat

Sistem memodelkan lima pompa air dengan empat perangkat virtual pada setiap pompa.

| Jenis Perangkat | Jumlah | Field | Rentang Normal |
|---|---:|---|---|
| Sensor tekanan hisap | 5 | suction_bar | 0,5–2 bar |
| Sensor tekanan buang | 5 | discharge_bar | 3–6 bar |
| Flowmeter | 5 | flow_m3h | 50–300 m³/jam |
| Motor pompa | 5 | current_a, motor_temp_c, status | 20–60 A dan 30–80 °C |
| **Total** | **20** | | |

Setiap perangkat menghasilkan sekitar satu pesan per detik sehingga total laju telemetri sistem mencapai sekitar 20 pesan per detik.

### 3.2 Daftar Pompa

| ID Pompa | Nama | Lokasi |
|---|---|---|
| PUMP-01 | Pompa Distribusi Utama 1 | Stasiun Utama — Zona A |
| PUMP-02 | Pompa Distribusi Utama 2 | Stasiun Utama — Zona A |
| PUMP-03 | Pompa Booster Utara | Stasiun Booster — Sektor Utara |
| PUMP-04 | Pompa Booster Selatan | Stasiun Booster — Sektor Selatan |
| PUMP-05 | Pompa Cadangan / Peak | Stasiun Utama — Ruang Cadangan B |

### 3.3 Skema Pesan JSON

Contoh pesan telemetri perangkat motor:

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

| Field | Keterangan |
|---|---|
| run_id | Identitas sesi simulasi. |
| event_id | Identitas unik pembacaan untuk deduplikasi. |
| tick_id | Nomor siklus simulasi. |
| machine_id | Identitas pompa. |
| device_id | Identitas perangkat. |
| device_type | Jenis perangkat. |
| timestamp | Waktu pembacaan dalam UTC. |
| data | Nilai telemetri sesuai jenis perangkat. |

Korelasi antarperangkat dilakukan berdasarkan kombinasi run_id, machine_id, dan tick_id agar pembacaan tekanan, debit, dan motor berasal dari siklus simulasi yang sama.

---

## 4. Desain Data Warehouse (Star Schema)

Data warehouse menggunakan MySQL 8.0 dengan database pid2b_dw. Struktur warehouse terdiri atas empat tabel fakta dan empat tabel dimensi.

### 4.1 Tabel Dimensi

| Tabel | Fungsi |
|---|---|
| dim_machine | Menyimpan identitas pompa, lokasi, tipe, kapasitas, tanggal pemasangan, dan jadwal servis. |
| dim_sensor | Menyimpan identitas perangkat, jenis sensor, lokasi, satuan, dan batas fisik pembacaan. |
| dim_time | Menyimpan atribut waktu UTC dan kalender WIB. |
| dim_failure_type | Menyimpan jenis kegagalan, tingkat keparahan, dan rekomendasi tindakan. |

### 4.2 Tabel Fakta

| Tabel | Granularitas | Fungsi |
|---|---|---|
| fact_machine_hourly | Pompa per jam | Menyimpan agregasi telemetri dan durasi operasional per jam. |
| fact_machine_daily | Pompa per hari WIB | Menyimpan agregasi harian dan availability. |
| fact_downtime_event | Episode downtime | Menyimpan waktu, jenis, dan durasi downtime. |
| fact_alert | Episode alert | Menyimpan jenis alert, waktu kejadian, waktu deteksi, dan detail pemicu. |

### 4.3 Diagram Star Schema

```mermaid
flowchart TB
    MACHINE["dim_machine"]
    SENSOR["dim_sensor"]
    TIME["dim_time"]
    FAILURE["dim_failure_type"]

    HOURLY["fact_machine_hourly"]
    DAILY["fact_machine_daily"]
    DOWNTIME["fact_downtime_event"]
    ALERT["fact_alert"]

    MACHINE --- HOURLY
    MACHINE --- DAILY
    MACHINE --- DOWNTIME
    MACHINE --- ALERT

    TIME --- HOURLY
    TIME --- DAILY
    TIME --- DOWNTIME
    TIME --- ALERT

    FAILURE --- DOWNTIME
    FAILURE --- ALERT

    SENSOR --- ALERT
    MACHINE --- SENSOR
```

### 4.4 Tabel Pendukung

| Tabel | Fungsi |
|---|---|
| master_thresholds | Menyimpan threshold deteksi signature, alert kritis, dan aturan validasi. |
| stream_window_metrics | Menyimpan hasil agregasi Spark Structured Streaming. |
| dq_audit_log | Menyimpan hasil audit data kotor berdasarkan sesi simulasi. |

Pemisahan tabel fakta dan dimensi memungkinkan analisis downtime, jumlah alert, kondisi mesin, serta tren availability berdasarkan pompa dan periode waktu.

---

## 5. Data Quality

### 5.1 Jenis dan Penanganan Data Kotor

Pemeriksaan kualitas data dilakukan sebelum agregasi agar data yang tidak valid tidak memengaruhi hasil analisis.

| Jenis Data Kotor | Metode Deteksi dan Penanganan |
|---|---|
| Missing value | Mendeteksi nilai null dan melakukan imputasi terbatas pada data yang sesuai. Nilai hilang tidak dianggap sebagai debit nol. |
| Out-of-range | Memeriksa batas fisik sensor dan mengeluarkan pembacaan tidak valid dari agregasi. |
| Inconsistent format | Menormalisasi format status seperti running, Run, dan run menjadi RUN. |
| Duplicate | Mengidentifikasi dan menghapus duplikasi berdasarkan event_id. |
| Stuck sensor | Mendeteksi debit identik selama minimal enam siklus berturut-turut ketika pompa RUN, dengan mempertimbangkan variasi sensor lainnya. |

### 5.2 Konfigurasi Injeksi Data Kotor

Persentase injeksi data kotor dapat diatur melalui konfigurasi environment.

| Jenis | Default Live | Default Backfill |
|---|---:|---:|
| Missing value | 2% | 0,5% |
| Out-of-range | 1% | 0,5% |
| Inconsistent format | 2% | 2% |
| Duplicate | — | 0,3% |

Simulator backfill juga menghasilkan skenario sensor macet untuk menguji kemampuan pipeline dalam mendeteksi pembacaan yang tidak berubah secara tidak wajar.

Pengguna dapat mengubah konfigurasi melalui file .env opsional berdasarkan template .env.example. Konfigurasi bawaan langsung digunakan apabila file .env tidak tersedia.

### 5.3 Hasil Audit Data Quality

Audit dilakukan pada dua jalur data: riwayat backfill tujuh hari dan simulator live. Setiap sesi memiliki catatan injeksi tersendiri (`injection_audit` untuk backfill dan `live_injection_ticks` untuk live) sehingga jumlah yang disisipkan dapat dibandingkan langsung dengan jumlah yang ditangkap ETL pada tabel `dq_audit_log`.

**Sesi backfill.** Pengujian dilakukan pada 5 Desember 2026 menggunakan sesi `backfill-7d-501be798` dengan total 40.464 pembacaan mentah.

| Jenis Data Kotor | Disisipkan | Tertangkap | Selisih | Tingkat Deteksi |
|---|---:|---:|---:|---:|
| Missing value | 44 | 44 | 0 | 100% |
| Out-of-range | 49 | 49 | 0 | 100% |
| Inconsistent format | 209 | 209 | 0 | 100% |
| Duplicate | 124 | 124 | 0 | 100% |
| Stuck sensor | 12 | 12 | 0 | 100% |
| **Total** | **438** | **438** | **0** | **100%** |

**Sesi live.** Pengujian dilakukan pada 6 Desember 2026 terhadap sesi simulator `41062e48-a0de-4390-871b-c96ef9fafde1` yang berjalan dengan persentase injeksi bawaan, sebanyak 27.900 pembacaan mentah. ETL dipicu manual melalui DAG `pid2b_etl`.

| Jenis Data Kotor | Disisipkan | Tertangkap | Selisih | Tingkat Deteksi |
|---|---:|---:|---:|---:|
| Missing value | 126 | 126 | 0 | 100% |
| Out-of-range | 52 | 52 | 0 | 100% |
| Inconsistent format | 121 | 121 | 0 | 100% |
| **Total** | **299** | **299** | **0** | **100%** |

Empat sesi live lain yang diproses pada ETL yang sama juga menunjukkan jumlah tertangkap yang sama dengan jumlah disisipkan. Duplikat dan sensor macet hanya disisipkan pada jalur backfill, sedangkan jalur live menyisipkan tiga jenis data kotor sesuai batas minimum ketentuan proyek.

Seluruh kasus data kotor yang disisipkan pada sesi pengujian tersebut berhasil terdeteksi.

Tingkat deteksi 100% merupakan hasil dari sesi simulasi yang diuji, bukan jaminan bahwa seluruh kemungkinan data kotor di lingkungan nyata selalu dapat terdeteksi.

### 5.4 Pembedaan Data Kotor dan Anomali Fisik

Sistem membedakan rentang operasi normal dengan batas fisik pembacaan yang valid.

Sebagai contoh:

- Arus motor sebesar 6,41 A ketika pompa RUN dan debit mendekati nol merupakan indikasi dry-run.
- Arus motor di atas 60 A tetapi masih berada dalam batas fisik sensor merupakan kondisi ambang kritis.
- Arus motor sebesar 999 A berada di luar batas fisik sensor dan dikategorikan sebagai data kotor.
- Debit nol ketika pompa DOWN merupakan pembacaan valid.
- Debit null merupakan nilai hilang dan tidak boleh langsung dianggap sebagai debit nol.

Dengan pendekatan tersebut, proses pembersihan data tidak menghilangkan indikasi kegagalan mesin yang valid.

---

## 6. Tantangan Signature Topik 2B

### 6.1 Deteksi Dry-Run

Dry-run terjadi ketika pompa tetap beroperasi meskipun aliran air mendekati nol.

Sistem mendeteksi kondisi dry-run menggunakan tiga syarat:

- Status motor RUN.
- Debit kurang dari 1 m³/jam.
- Arus motor kurang dari 15 A.

Ketiga kondisi harus terpenuhi selama tiga siklus berturut-turut.

**Hasil pengujian PUMP-02:**

| Parameter | Hasil |
|---|---|
| Waktu kejadian (UTC) | 5 Desember 2026, 15:02:21 |
| Waktu deteksi (UTC) | 5 Desember 2026, 15:02:24 |
| Debit | 0,08 m³/jam |
| Arus motor | 6,41 A |
| Status | RUN |
| Waktu deteksi sejak kejadian | 3 detik |
| Hasil | DRY_RUN terdeteksi |

Deteksi berbasis siklus memungkinkan episode singkat teridentifikasi tanpa harus menunggu agregasi window satu menit selesai.

### 6.2 Deteksi Kavitasi

Kavitasi dideteksi melalui kombinasi tekanan hisap rendah dan fluktuasi debit yang tinggi.

Aturan yang digunakan:

- Tekanan hisap kurang dari 0,5 bar.
- Standar deviasi debit lebih dari 30 m³/jam.
- Pengamatan menggunakan empat siklus berurutan.

**Hasil pengujian PUMP-03:**

| Parameter | Hasil |
|---|---|
| Waktu kejadian (UTC) | 5 Desember 2026, 15:02:21 |
| Waktu deteksi (UTC) | 5 Desember 2026, 15:02:25 |
| Tekanan hisap minimum | 0,19 bar |
| Standar deviasi debit | 64,81 m³/jam |
| Waktu deteksi sejak kejadian | 4 detik |
| Hasil | CAVITATION terdeteksi |

Hasil tersebut menunjukkan bahwa sistem dapat mengidentifikasi kondisi kavitasi ketika gangguan sedang berlangsung.

### 6.3 Alert Ambang Kritis

Selain deteksi signature, Spark Structured Streaming menghasilkan alert ketika pembacaan melewati threshold operasional.

| Jenis Alert | Aturan |
|---|---|
| CRITICAL_CURRENT | Arus motor > 60 A |
| CRITICAL_TEMP | Suhu motor > 80 °C |
| CRITICAL_PRESSURE | Tekanan buang > 6 bar |

Pada pengujian versi terbaru tanggal 6 Desember 2026, seluruh kondisi kritis berhasil muncul secara otomatis melalui simulator tanpa injeksi MQTT manual.

| Pompa | Jenis Alert | Jumlah Kejadian Teramati |
|---|---|---:|
| PUMP-02 | CRITICAL_CURRENT | 15 |
| PUMP-03 | CRITICAL_TEMP | 15 |
| PUMP-04 | CRITICAL_PRESSURE | 14 |
| **Total** | | **44** |

PUMP-01 dan PUMP-05 tetap menjadi pompa sehat sebagai pembanding.

### 6.4 Availability Harian

Availability dihitung berdasarkan durasi operasional pompa pada setiap hari kalender WIB.

```math
Availability = \frac{T_{RUN}}{T_{RUN}+T_{DOWN\ unplanned}}\times100\%
```

Keterangan:

- T_RUN: total durasi pompa beroperasi.
- T_DOWN unplanned: total durasi pompa berhenti tanpa rencana.

Planned downtime dan periode tanpa data tidak dimasukkan ke dalam penyebut. Durasi yang melintasi tengah malam dibagi berdasarkan tanggal kalender WIB.

Apabila penyebut bernilai nol, availability ditampilkan sebagai N/A.

### 6.5 Hasil Analisis Historis

Hasil pengamatan dashboard pada 5 Desember 2026 untuk periode 29 November–5 Desember 2026:

| Pompa | Unplanned Downtime (Menit) | Kejadian Down | Alert Unik | Rata-Rata Availability |
|---|---:|---:|---:|---:|
| PUMP-04 | 170,68 | 46 | 0 | 98,30% |
| PUMP-02 | 90,00 | 1 | 50 | 99,11% |
| PUMP-03 | 0,00 | 0 | 50 | 100% |
| PUMP-01 | 0,00 | 0 | 0 | 100% |
| PUMP-05 | 0,00 | 0 | 0 | 100% |

Data tersebut merupakan snapshot sebelum penambahan skenario alert kritis otomatis pada simulator versi terbaru.

Dashboard menampilkan tren availability harian, rata-rata debit, ranking downtime, jumlah alert, dan riwayat kejadian downtime.

---

## 7. Skenario Simulasi Otomatis

Profil demo menggunakan siklus berulang selama 20 detik.

| Pompa | Fase Detik 6–13 | Fase Detik 15–17 |
|---|---|---|
| PUMP-01 | Normal | Normal |
| PUMP-02 | Dry-run | Arus motor kritis |
| PUMP-03 | Kavitasi | Suhu motor kritis |
| PUMP-04 | Unplanned downtime | Tekanan buang kritis |
| PUMP-05 | Normal | Normal |

Di luar fase gangguan tersebut, pompa menghasilkan pembacaan normal.

Seluruh skenario berjalan secara otomatis setelah Docker Compose dijalankan. Pengguna tidak perlu memanggil script simulator atau melakukan injeksi pesan secara manual untuk mendemonstrasikan kondisi tersebut.

---

## 8. Streaming KPI dan Dashboard

Spark Structured Streaming menghasilkan agregasi berdasarkan window satu menit dan sepuluh menit.

Informasi yang dihasilkan meliputi:

- Rata-rata arus motor per pompa.
- Arus motor maksimum per pompa.
- Rata-rata debit per pompa.
- Total debit stasiun.
- Alert kondisi signature dan ambang kritis.

Dashboard Flask menyediakan lima bagian utama:

| Bagian Dashboard | Informasi |
|---|---|
| Ringkasan | Total debit, availability, downtime, dan jumlah alert. |
| Streaming & Alert | Agregasi window 1 dan 10 menit serta daftar alert. |
| Historis WIB & Peringkat | Ranking pompa, tren availability, tren debit, dan riwayat downtime. |
| Master Data & Ambang | Identitas pompa, perangkat, lokasi, dan threshold deteksi. |
| Audit Kualitas Data | Perbandingan jumlah data kotor yang disisipkan dan tertangkap. |

Dashboard memperbarui data secara berkala sehingga pengguna dapat memantau perubahan kondisi tanpa memuat ulang halaman secara manual.

---

## 9. Orkestrasi Apache Airflow

Sistem menggunakan dua DAG.

### 9.1 DAG pid2b_etl

DAG dijalankan secara otomatis setiap jam.

```mermaid
flowchart LR
    A[check_sources] --> B[batch_etl]
    B --> C[verify_warehouse]
```

| Task | Fungsi |
|---|---|
| check_sources | Memeriksa kesiapan sumber data. |
| batch_etl | Melakukan pembersihan, transformasi, dan pemuatan warehouse. |
| verify_warehouse | Memvalidasi cakupan data historis tujuh hari untuk seluruh pompa. |

### 9.2 DAG pid2b_backfill_7d

DAG digunakan untuk menghasilkan ulang data historis melalui Airflow UI.

```mermaid
flowchart LR
    A[backfill_7d] --> B[batch_etl_after_backfill]
    B --> C[verify_warehouse]
```

Pengujian menunjukkan bahwa kedua DAG berhasil dijalankan. Eksekusi ETL secara terjadwal maupun melalui manual trigger Airflow juga berhasil.

---

## 10. Hasil Pengujian Sistem

Pengujian dilakukan terhadap pipeline, skala telemetri, deteksi signature, data quality, warehouse, orkestrasi, dashboard, dan pemakaian sumber daya.

| Pengujian | Hasil |
|---|---|
| Startup Docker Compose tanpa .env | Berhasil |
| Simulator 20 perangkat | Berhasil |
| Throughput sekitar 20 pesan/detik | Berhasil (±21 dokumen/detik masuk MongoDB) |
| Ingestion MQTT | 600 pesan |
| Ingestion Kafka | 600 pesan |
| Penyimpanan MongoDB | 600 pesan |
| Spark window 1 menit | Berhasil |
| Spark window 10 menit | Berhasil |
| Deteksi dry-run | Berhasil |
| Deteksi kavitasi | Berhasil |
| Alert arus kritis | Berhasil |
| Alert suhu kritis | Berhasil |
| Alert tekanan kritis | Berhasil |
| Profil simulator normal tanpa alert | Berhasil (tidak ada alert baru selama 60 detik) |
| Availability harian | Berhasil |
| Backfill tujuh hari | Berhasil |
| Audit lima jenis data kotor (backfill) | Berhasil, 438/438 |
| Audit tiga jenis data kotor (live) | Berhasil, 299/299 |
| Star schema 4 fakta dan 4 dimensi | Berhasil |
| Airflow scheduled run | Berhasil |
| Airflow backfill | Berhasil |
| Dashboard real-time dan historis | Berhasil |
| Total pemakaian memori seluruh kontainer | ±3,2 GB (sebelum optimasi ±5 GB) |
| Automated regression testing | 46 tes: 42 lulus, 4 dilewati (lihat keterangan) |

Hasil verifikasi end-to-end menunjukkan kesesuaian jumlah pesan antara MQTT, Kafka, dan MongoDB sebanyak 600 pesan selama sesi pengujian 30 detik.

Suite regresi berisi 46 tes. Pada pengujian 6 Desember 2026 di dalam kontainer aplikasi, 42 tes lulus dan 4 tes dilewati (*skipped*) karena memerlukan database QA terisolasi atau image Spark. Keempat tes tersebut tidak gagal; tes tersebut memang hanya dijalankan pada lingkungan khusus tersebut.

### 10.1 Kendala dan Penyelesaian

| Kendala | Penyebab | Penyelesaian |
|---|---|---|
| Spark timeout saat mengunduh konektor Kafka | Unduhan dependensi pertama kali melalui internet | Dijalankan ulang; konektor disimpan pada volume `spark_ivy` sehingga tidak diunduh ulang. |
| Masalah DNS Docker saat ETL | Gangguan jaringan internal Docker sementara | Berhasil setelah dijalankan ulang. |
| Sistem tidak dapat berjalan pada laptop dengan alokasi Docker 4 GB | Spark, Kafka, MongoDB, dan MySQL memakai pengaturan memori bawaan yang mengambil memori sebanyak yang tersedia; webserver Airflow menjalankan empat worker. Total pemakaian ±5 GB. | Membatasi heap Spark (768 MB) dan Kafka (256 MB), cache MongoDB (256 MB), buffer pool MySQL (64 MB), mengurangi worker webserver Airflow menjadi satu, dan memberi batas memori per layanan. Total turun menjadi ±3,2 GB tanpa mengubah skala data (20 perangkat, 1 pesan/detik, tujuh hari riwayat). |
| Build gagal karena timeout ke Docker Hub | Opsi `--build` selalu memeriksa metadata image dasar ke Docker Hub; koneksi tidak stabil | Menjalankan `docker compose up -d` tanpa `--build` setelah image pertama kali berhasil dibuat; langkah ini didokumentasikan di README. |
| Airflow UI (`localhost:8080`) belum dapat dibuka walau kontainer berstatus Up, dan terasa lambat saat dibuka | Webserver baru siap setelah migrasi database, pembuatan user, dan scheduler selesai (1–3 menit). Selain itu, optimasi memori membuat webserver Airflow hanya memakai satu worker. | Airflow memang perlu ditunggu beberapa menit. Pengguna diarahkan untuk menunggu baris `Listening at` pada log Airflow. Lambatnya Airflow saat dibuka merupakan konsekuensi yang disengaja dari optimasi memori, bukan kesalahan sistem. Keduanya didokumentasikan di README. |

---

## 11. Tiga Temuan Berbasis Data

Analisis berikut menggunakan snapshot pengujian historis tanggal 5 Desember 2026.

### Temuan 1 — PUMP-04 Memiliki Unplanned Downtime Tertinggi

PUMP-04 mencatat unplanned downtime sebesar 170,68 menit dengan 46 kejadian berhenti dan rata-rata availability sebesar 98,30%.

Sebagai pembanding, PUMP-02 mencatat downtime sebesar 90 menit, sedangkan tiga pompa lainnya tidak mengalami unplanned downtime pada periode pengamatan tersebut.

PUMP-04 menyumbang sekitar 65,5% dari total unplanned downtime yang tercatat pada ranking pompa.

**Analisis:**

PUMP-04 merupakan prioritas utama dalam pemeriksaan operasional berdasarkan akumulasi downtime dan frekuensi kejadian berhenti.

**Rekomendasi:**

Melakukan pemeriksaan terhadap panel motor, proteksi overload, sistem kelistrikan, dan komponen mekanis pompa.

### Temuan 2 — Dry-Run Dapat Terdeteksi Ketika Pompa Masih Beroperasi

PUMP-02 menghasilkan pembacaan debit sebesar 0,08 m³/jam dan arus motor sebesar 6,41 A ketika status motor masih RUN.

Sistem berhasil mendeteksi kondisi tersebut dalam tiga detik. Pada snapshot historis, PUMP-02 juga mencatat 50 alert unik, 90 menit unplanned downtime, dan rata-rata availability sebesar 99,11%.

**Analisis:**

Status RUN tidak selalu menunjukkan bahwa pompa beroperasi secara normal. Korelasi antara debit, arus, dan status diperlukan untuk mengidentifikasi dry-run sebelum atau ketika gangguan terjadi.

Keberadaan downtime dan dry-run pada pompa yang sama tidak secara otomatis membuktikan hubungan sebab-akibat antara keduanya.

**Rekomendasi:**

Memeriksa level reservoir, suplai air, katup hisap, dan mekanisme proteksi dry-run.

### Temuan 3 — Availability Tinggi Tidak Selalu Menunjukkan Kondisi Pompa Sehat

PUMP-03 memiliki rata-rata availability sebesar 100% dan tidak mencatat unplanned downtime, tetapi menghasilkan 50 alert unik pada periode pengamatan.

Salah satu kejadian kavitasi menunjukkan tekanan hisap sebesar 0,19 bar dan standar deviasi debit sebesar 64,81 m³/jam. Kondisi tersebut terdeteksi dalam empat detik.

**Analisis:**

Pompa dapat mengalami gangguan meskipun tetap beroperasi. Availability hanya mengukur ketersediaan operasional, bukan seluruh aspek kesehatan mesin.

Oleh karena itu, availability perlu dianalisis bersama jumlah alert dan kondisi sensor.

**Rekomendasi:**

Memeriksa jalur hisap, saringan, tekanan masuk, dan kondisi operasional pompa sebelum gangguan berkembang menjadi kerusakan yang lebih serius.

---

## 12. Reprodusibilitas Sistem

Seluruh komponen berjalan secara lokal menggunakan Docker Compose.

Pada startup pertama, sistem dibangun dan dijalankan dengan perintah:

```sh
docker compose up --build -d
```

Untuk menjalankan ulang setelah image berhasil dibuat, cukup gunakan perintah berikut. Perintah ini tidak memerlukan koneksi internet:

```sh
docker compose up -d
```

Pembuatan file .env dan instalasi Python secara manual tidak diperlukan untuk konfigurasi bawaan.

| Antarmuka | Alamat |
|---|---|
| Dashboard Flask | http://localhost:5000 |
| Apache Airflow | http://localhost:8080 |

Kredensial bawaan Airflow untuk simulasi lokal:

- Username: admin
- Password: admin

File .env.example disediakan sebagai template konfigurasi opsional.

Simulator, ingestion, penyimpanan data mentah, streaming, backfill awal, ETL terjadwal, warehouse, dan dashboard terintegrasi dalam satu sistem.

### 12.1 Kebutuhan Sumber Daya

Agar dapat dijalankan pada komputer dengan sumber daya terbatas, setiap layanan diberi batas memori pada `docker-compose.yml`. Sistem membutuhkan alokasi memori Docker minimal 4 GB dan ruang disk kosong sekitar 15 GB.

| Layanan | Pengaturan | Pemakaian Terukur |
|---|---|---:|
| Spark Structured Streaming | Driver memory 768 MB, Spark UI dinonaktifkan | ±1,1 GB |
| Apache Airflow | Satu worker webserver | ±1,1 GB |
| Kafka | Heap JVM 256 MB | ±420 MB |
| MongoDB | Cache WiredTiger 256 MB | ±270 MB |
| MySQL | Buffer pool 64 MB, performance schema dinonaktifkan | ±180 MB |
| Layanan Python dan Mosquitto | Batas 64–384 MB | ±150 MB |
| **Total** | | **±3,2 GB** |

Apabila satu layanan mencapai batas memorinya, hanya layanan tersebut yang dimatikan dan dijalankan ulang secara otomatis, sedangkan layanan lain tetap berjalan.

Optimasi ini memiliki konsekuensi yang disengaja: **Airflow UI (`http://localhost:8080`) perlu ditunggu beberapa menit setelah startup dan terasa sedikit lebih lambat saat dibuka**, karena webserver hanya memakai satu worker. Fungsi Airflow tidak berubah; DAG tetap terjadwal dan berjalan normal. Kelompok memilih kompromi ini agar sistem dapat dijalankan pada komputer dengan alokasi memori Docker 4 GB.

Petunjuk lengkap instalasi, konfigurasi, demonstrasi, uji skenario, pengujian otomatis, dan troubleshooting tersedia pada README.md.

---

## 13. Kesimpulan

Proyek PID-C-002 berhasil mengimplementasikan pipeline pengolahan dan integrasi data end-to-end untuk pemantauan stasiun pompa air menggunakan seluruh komponen core stack yang ditentukan.

Sistem mampu menghasilkan telemetri dari 20 perangkat virtual, melakukan pengolahan real-time menggunakan Spark Structured Streaming, menyimpan data mentah pada MongoDB, serta menjalankan ETL Pandas melalui Apache Airflow untuk mengisi data warehouse MySQL.

Tantangan signature Topik 2B berupa deteksi dry-run, kavitasi, dan availability harian berhasil diimplementasikan dan diuji. Sistem juga mendukung alert ambang kritis, pemantauan downtime, serta pemeriksaan kualitas data.

Seluruh data kotor yang disisipkan berhasil terdeteksi, baik pada sesi backfill (438 dari 438 kasus) maupun sesi live (299 dari 299 kasus). Dari 46 tes regresi, 42 tes lulus dan 4 tes dilewati karena memerlukan lingkungan QA khusus.

Dashboard Flask memungkinkan pengguna memantau kondisi real-time dan historis, sedangkan Docker Compose memastikan seluruh sistem dapat dijalankan secara terintegrasi tanpa konfigurasi manual tambahan untuk penggunaan bawaan. Setelah optimasi memori, seluruh sistem dapat berjalan dengan pemakaian sekitar 3,2 GB.

---

## 14. Pernyataan Penggunaan AI Generatif

Kelompok menyatakan secara terbuka bahwa AI generatif digunakan secara **ekstensif** dalam proyek ini. Sebagian besar kode program, pengujian otomatis, konfigurasi, dan dokumentasi disusun dengan bantuan AI. Peran anggota kelompok terutama berada pada menentukan kebutuhan berdasarkan ketentuan dosen, mengarahkan AI, meninjau dan memilih hasil, menjalankan pengujian, menelusuri serta memperbaiki kesalahan, dan memastikan sistem benar-benar berjalan.

### Alat yang Digunakan

- OpenAI ChatGPT.
- OpenAI Codex.
- Gemini Antigravity.
- Claude Code (Anthropic).

### Bagian yang Dibantu AI

| Bagian | Tingkat Bantuan AI | Peran Anggota Kelompok |
|---|---|---|
| Analisis kebutuhan dan ketentuan proyek | Sedang | Membaca ketentuan dosen, menentukan varian, dan memeriksa kesesuaian hasil dengan kriteria penerimaan. |
| Kode simulator, bridge, writer, dan Spark Structured Streaming | Tinggi | Menentukan skenario gangguan dan aturan deteksi, menjalankan, serta memverifikasi hasil pada dashboard dan database. |
| ETL Pandas, aturan data quality, dan perhitungan availability | Tinggi | Menentukan jenis data kotor dan rumus availability, serta mencocokkan jumlah disisipkan dan tertangkap. |
| Skema data warehouse dan DAG Airflow | Tinggi | Meninjau rancangan star schema dan memastikan DAG berjalan terjadwal. |
| Dashboard Flask | Tinggi | Menentukan informasi yang ditampilkan dan meninjau tampilan. |
| Konfigurasi Docker Compose dan optimasi memori | Tinggi | Mengidentifikasi bahwa sistem gagal berjalan pada laptop 4 GB, menguji hasil optimasi pada perangkat nyata, dan mengukur pemakaian memori. |
| Debugging dan troubleshooting | Tinggi | Melaporkan gejala, menjalankan perintah diagnosis, dan menguji perbaikan. |
| Pengujian otomatis dan verifikasi end-to-end | Tinggi | Menjalankan pengujian dan memeriksa hasilnya. |
| README.md dan laporan | Tinggi | Menentukan isi yang dibutuhkan, meninjau ketepatan angka dan klaim, serta menyunting teks. |

### Verifikasi dan Tanggung Jawab

Hasil yang dibantu AI tidak diterima begitu saja. Setiap hasil diperiksa melalui pengujian lokal, pengujian regresi, verifikasi end-to-end, kueri langsung ke MongoDB dan MySQL, serta pengamatan pada dashboard dan Apache Airflow. Angka yang dicantumkan dalam laporan ini berasal dari hasil eksekusi sistem, bukan dari perkiraan AI.

Meskipun porsi bantuan AI besar, tanggung jawab terhadap implementasi, interpretasi hasil, dan penjelasan setiap komponen tetap berada pada anggota kelompok sesuai pembagian peran masing-masing. Setiap anggota berkewajiban memahami isi dari repository.
