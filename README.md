# PID-C-002 · Stasiun Pompa Air

**Proyek akhir mata kuliah Pemrosesan Dan Infrastruktur Data, Topik 2B (Industrial Predictive Maintenance).** Lima pompa distribusi air bersih menghasilkan telemetri dari 20 perangkat virtual. Sistem lokal ini menjawab tiga pertanyaan: apakah pompa yang sedang berjalan kehilangan aliran atau mengalami kavitasi, berapa debit stasiun saat ini, dan pompa mana yang paling lama berhenti tanpa rencana selama periode pengamatan?

Simulator mengirim pembacaan langsung setiap detik. Saat instalasi pertama, sistem juga membuat riwayat sintetis tujuh hari agar downtime, availability harian WIB dan kualitas data dapat diperiksa pada sesi demo yang sama. Seluruh komponen berjalan di Docker.

## Daftar isi

1. [Peringatan sebelum menjalankan](#peringatan-sebelum-menjalankan)
2. [Kebutuhan sistem](#kebutuhan-sistem)
3. [Menjalankan dari nol sampai selesai](#menjalankan-dari-nol-sampai-selesai)
4. [Memastikan sistem sudah siap](#memastikan-sistem-sudah-siap)
5. [Demonstrasi melalui dashboard dan Airflow](#demonstrasi-melalui-dashboard-dan-airflow)
6. [Uji skenario](#uji-skenario)
7. [Arsitektur dan alur data](#arsitektur-dan-alur-data)
8. [Perangkat, pesan dan aturan operasi](#perangkat-pesan-dan-aturan-operasi)
9. [Mengubah data kotor](#mengubah-data-kotor-opsional)
10. [Penggunaan memori](#penggunaan-memori)
11. [Folder `scripts/` dan `tests/`](#folder-scripts-dan-tests)
12. [Troubleshooting](#troubleshooting)
13. [Menghentikan atau mengulang demo](#menghentikan-atau-mengulang-demo)
14. [Struktur repositori](#struktur-repositori)

## Peringatan sebelum menjalankan

> [!WARNING]
> Baca bagian ini dulu. Sebagian besar kegagalan saat mencoba di komputer lain berasal dari poin-poin di bawah, bukan dari kode.

1. **Startup pertama butuh internet stabil dan waktu.** Docker mengunduh sekitar 3 GB image dasar (Airflow, Spark, MongoDB, MySQL, Kafka) dan Spark mengunduh konektor Kafka saat pertama kali jalan. Jika koneksi ke Docker Hub putus di tengah jalan, build gagal dengan pesan `failed to resolve source metadata ... connectex: A connection attempt failed`. Ulangi perintahnya atau pindah jaringan (misalnya hotspot HP); beberapa jaringan kampus/kos memblokir Docker Hub.
2. **Pakai `--build` hanya pada startup pertama atau setelah `Dockerfile`/`requirements.txt` berubah.** Dengan `--build`, Docker selalu menghubungi Docker Hub untuk memeriksa image dasar meskipun image sudah ada di komputer. Untuk menjalankan ulang sehari-hari cukup `docker compose up -d`, yang tidak memerlukan internet.
3. **"Up" belum berarti siap. Airflow (`http://localhost:8080`) memang perlu ditunggu beberapa menit.** Setelah kontainernya `Up`, Airflow masih menjalankan migrasi database → buat user admin → scheduler → webserver, sehingga halaman baru bisa dibuka 1–3 menit kemudian. **Proyek ini juga sudah diberi optimasi memori agar dapat berjalan di laptop 4 GB** (webserver Airflow hanya memakai 1 worker dan memorinya dibatasi). Akibatnya, Airflow terasa **sedikit lebih lambat saat dibuka**, baik saat pertama kali dimuat maupun saat berpindah halaman. Ini perilaku yang disengaja, bukan error: jika `localhost:8080` belum terbuka atau lama memuat, tunggu lalu muat ulang. Dashboard butuh satu jendela Spark (±1 menit) sebelum angka live muncul. Lihat [Memastikan sistem sudah siap](#memastikan-sistem-sudah-siap).
4. **Sistem membutuhkan sekitar 3,2 GB RAM untuk kontainer.** Di Docker Desktop, alokasikan minimal **4 GB** memori. Setiap layanan sudah diberi batas memori di `docker-compose.yml`; lihat [Penggunaan memori](#penggunaan-memori).
5. **Port berikut harus kosong:** 1883 (MQTT), 9092 (Kafka), 27017 (MongoDB), 3306 (MySQL), 8080 (Airflow), 5000 (Flask). MySQL atau MongoDB lokal yang sudah terpasang di laptop sering bentrok dengan port 3306/27017.
6. **`docker compose down -v` menghapus semua data** (riwayat warehouse, MongoDB, Kafka, checkpoint Spark). Jangan dijalankan sesaat sebelum demo kecuali memang ingin mulai dari nol.
7. **`scripts/verify.sh` menulis data uji ke sistem** dan sempat menghentikan simulator. Jalankan di luar sesi demo karena angka dashboard ikut berubah.
8. **Mengganti kata sandi di `.env` setelah volume MySQL dibuat tidak mengubah akun yang sudah ada.** Jika ingin mengganti kredensial, lakukan sebelum startup pertama atau reset volume.
9. **Jangan meng-commit `.env`.** Berkas ini sudah ada di `.gitignore`; yang di-commit hanya `.env.example`.

## Kebutuhan sistem

| Kebutuhan | Minimum | Catatan |
|---|---|---|
| Sistem operasi | Windows 10/11, macOS, atau Linux | Windows memakai Docker Desktop dengan backend WSL 2 dan **Linux containers**. |
| Docker | Docker Desktop terbaru, atau Docker Engine + plugin Compose v2 | Perintah yang dipakai adalah `docker compose` (dengan spasi), bukan `docker-compose`. |
| RAM untuk Docker | 4 GB | Pemakaian terukur ±3,2 GB setelah semua layanan berjalan dan DAG selesai satu kali. |
| Ruang disk kosong | ±15 GB | Image proyek ±7 GB, ditambah cache build dan volume data yang tumbuh selama simulator berjalan. |
| Git | Versi apa saja | Untuk mengambil repositori. |
| Python di komputer | Tidak wajib | Semua kode, termasuk unit test, dapat dijalankan di dalam kontainer. |

## Menjalankan dari nol sampai selesai

Semua perintah di bawah dijalankan dari terminal (PowerShell, Command Prompt, Git Bash, atau terminal Linux/macOS). Kecuali disebutkan lain, perintahnya sama di semua sistem operasi.

### Langkah 1 — Periksa prasyarat

Nyalakan Docker Desktop dan tunggu sampai statusnya *Engine running*. Lalu jalankan:

```sh
git --version
docker info
docker compose version
```

`docker info` harus menampilkan bagian **Server**. Jika muncul pesan *cannot connect to the Docker daemon*, Docker belum siap.

Di Docker Desktop, buka **Settings → Resources** dan pastikan **Memory** minimal 4 GB. Pada backend WSL 2 di Windows, batas memori diatur lewat berkas `%UserProfile%\.wslconfig`:

```ini
[wsl2]
memory=4GB
```

Setelah mengubah `.wslconfig`, jalankan `wsl --shutdown` lalu nyalakan ulang Docker Desktop.

### Langkah 2 — Ambil kode

```sh
git clone --branch main https://github.com/mcbintang/PID-C-002.git
cd PID-C-002
```

Semua perintah berikutnya dijalankan dari folder ini (folder yang berisi `docker-compose.yml`).

### Langkah 3 — Konfigurasi (opsional)

Docker Compose sudah memiliki nilai bawaan untuk semua variabel, jadi langkah ini boleh dilewati. Buat `.env` hanya jika ingin mengubah kata sandi, port dashboard, atau persentase data kotor:

```sh
# PowerShell
Copy-Item .env.example .env
# Git Bash / Linux / macOS
cp .env.example .env
```

Lalu edit `.env` sesuai kebutuhan. Isi tiap variabel dijelaskan di dalam `.env.example`.

### Langkah 4 — Build dan jalankan (pertama kali)

```sh
docker compose up --build -d
```

Proses ini memakan 5–15 menit pada startup pertama, tergantung kecepatan internet. `-d` membuat semua layanan berjalan di latar belakang sehingga terminal bisa dipakai lagi.

Jika build gagal karena koneksi ke Docker Hub, tarik image Airflow (yang paling besar) secara terpisah lalu ulangi:

```sh
docker pull apache/airflow:2.10.5
docker compose up --build -d
```

### Langkah 5 — Tunggu sampai siap

Ikuti log Airflow sampai muncul baris `Listening at: http://0.0.0.0:8080`, lalu tekan `Ctrl+C` (ini hanya menutup tampilan log, kontainernya tetap berjalan):

```sh
docker compose logs -f airflow
```

Log Airflow memuat ratusan baris `SyntaxWarning: invalid escape sequence` dari paket Azure bawaan image. Peringatan ini tidak berbahaya dan bisa diabaikan.

> [!NOTE]
> Karena optimasi memori (lihat [Penggunaan memori](#penggunaan-memori)), Airflow sengaja dijalankan dengan sumber daya minimal. Halaman `http://localhost:8080` akan terasa sedikit lebih lambat saat dibuka dan saat berpindah halaman. Ini normal. Jika muncul *connection refused* atau halaman lama memuat, tunggu sebentar lalu muat ulang.

Lanjutkan dengan [Memastikan sistem sudah siap](#memastikan-sistem-sudah-siap).

### Langkah 6 — Buka antarmuka

| Antarmuka | Alamat | Login | Tanda siap |
|---|---|---|---|
| Dashboard Flask | http://localhost:5000 | — | Inventaris menampilkan lima pompa dan 20 perangkat. Riwayat muncul setelah ETL dan metrik live setelah Spark memproses jendela pertama. |
| Apache Airflow | http://localhost:8080 | **admin** / **admin** | Daftar DAG memuat `pid2b_etl` dan `pid2b_backfill_7d`. |

Jika kredensial Airflow diubah di `.env`, gunakan nilai `AIRFLOW_ADMIN_USER` dan `AIRFLOW_ADMIN_PASSWORD` dari berkas tersebut.

### Langkah 7 — Menjalankan lagi di lain waktu

Setelah startup pertama berhasil, jalankan tanpa `--build`:

```sh
docker compose up -d
```

Data lama (riwayat warehouse, MongoDB, Kafka) tetap tersimpan di volume Docker. Ulangi Langkah 5 sebelum membuka Airflow.

Gunakan `docker compose up --build -d` lagi hanya jika ada perubahan pada `src/Dockerfile*` atau `requirements.txt`. Perubahan pada berkas Python di `src/` cukup diikuti dengan `docker compose up -d --build <nama-layanan>` untuk layanan yang terkait, atau `docker compose restart spark-streaming airflow` untuk dua layanan yang me-mount `src/` langsung.

### Langkah 8 — Berhenti

```sh
docker compose stop      # hentikan, data dan kontainer tetap ada
docker compose down      # hapus kontainer dan jaringan, data di volume tetap ada
```

Lihat [Menghentikan atau mengulang demo](#menghentikan-atau-mengulang-demo) untuk reset penuh.

## Memastikan sistem sudah siap

Jalankan pemeriksaan berikut secara berurutan. Jika satu langkah gagal, lihat [Troubleshooting](#troubleshooting) sebelum lanjut.

**1. Status kontainer**

```sh
docker compose ps -a
```

| Layanan | Status yang benar |
|---|---|
| `mqtt`, `kafka`, `mongodb`, `mysql`, `mqtt-kafka-bridge`, `dashboard` | `Up ... (healthy)` |
| `simulator`, `kafka-mongo-writer`, `spark-streaming`, `airflow` | `Up` |
| `warehouse-init` | **`Exited (0)`**. Ini berarti berhasil: tugas sekali jalan untuk membuat riwayat tujuh hari dan memuat warehouse sudah selesai. Airflow baru mulai setelah tugas ini selesai. |

Tanda masalah: status `Restarting`, `Exited (1)`, `Exited (137)`, atau `warehouse-init` dengan kode selain 0.

**2. Endpoint web**

```sh
curl http://localhost:5000/health
curl http://localhost:8080/health
```

Di PowerShell gunakan `curl.exe` agar tidak tertukar dengan alias `Invoke-WebRequest`. Keduanya harus membalas JSON. *Connection refused* pada port 8080 berarti webserver Airflow belum selesai startup; tunggu lalu ulangi.

**3. Data mengalir ke MongoDB**

```sh
docker compose exec mongodb mongosh --quiet pid2b_raw --eval "db.telemetry.countDocuments()"
```

Jalankan dua kali dengan jeda 10 detik. Angkanya harus naik sekitar 200 (20 perangkat × 1 pesan/detik).

**4. Spark menulis hasil jendela**

```sh
docker compose exec mysql mysql -upid2b_user -pchange_me_mysql_user pid2b_dw -e "SELECT window_type, machine_id, window_start, avg_current_a, avg_flow_m3h FROM stream_window_metrics ORDER BY window_end DESC LIMIT 5;"
```

Harus ada baris dengan `window_start` beberapa menit terakhir (waktu UTC). Ganti `change_me_mysql_user` jika `MYSQL_PASSWORD` diubah di `.env`.

**5. Pemakaian memori**

```sh
docker stats --no-stream
```

Kolom `MEM USAGE / LIMIT` menunjukkan pemakaian setiap layanan terhadap batasnya. Jika sebuah layanan terus restart, periksa apakah ia dimatikan karena kehabisan memori:

```sh
docker inspect pid-c-002-spark-streaming-1 --format "{{.State.OOMKilled}}"
```

Hasil `true` berarti layanan tersebut mencapai batas memorinya. Ganti `spark-streaming` dengan nama layanan yang bermasalah.

## Demonstrasi melalui dashboard dan Airflow

Mulai dari dashboard. Pilih **7 Hari WIB** untuk membandingkan periode terkini atau **Semua Data** untuk melihat seluruh riwayat yang tersedia. Saat tab terlihat, halaman mengambil pembaruan setiap tiga detik. Tombol mode tampilan mengubah tema. Pada layar kecil, buka menu navigasi untuk berpindah bagian.

| Urutan | Buka | Apa yang ditunjukkan kepada penguji |
|---|---|---|
| 1 | **Ringkasan** | Tunjukkan inventaris, jumlah alert unik, total downtime tak terencana, rata-rata availability dan cakupan hari. Total debit stasiun menjumlahkan rata-rata debit pompa yang valid pada jendela satu menit terbaru. Baca juga cakupannya: **Parsial** berarti baru sebagian pompa menyumbang nilai, **Lengkap** berarti seluruh pompa tercakup. Debit nol saat pompa berhenti adalah nilai valid. |
| 2 | **Master Data & Ambang** | Cocokkan ID pompa dengan lokasi, tipe, kapasitas nominal dan jadwal servis. Tabel ambang menampilkan aturan MySQL yang dipakai untuk membaca kejadian pada bagian berikutnya. |
| 3 | **Streaming & Alert** | Bandingkan baris jendela 1 dan 10 menit, arus rata-rata/maksimum, tekanan hisap dan debit. Di daftar alert, baca mesin, kode, sumber, waktu kejadian, waktu deteksi (UTC) dan detail pemicu. Cari sumber `stream` serta pasangan pompa/kode pada [tabel skenario live](#satu-putaran-demo-live). Beri waktu beberapa siklus dan pemrosesan Spark. Sumber `batch` menunjukkan hasil pengolahan historis. |
| 4 | **Historis WIB & Peringkat** | Lihat pompa dengan menit downtime tak terencana dan jumlah alert tertinggi pada periode pilihan. Bandingkan grafik availability dan debit harian. Buka tab rincian harian untuk melihat durasi per pompa, lalu tab downtime untuk memeriksa waktu mulai, selesai, jenis dan durasi episode. Bandingkan PUMP-02 dan PUMP-04 dengan pompa sehat. |
| 5 | **Audit Kualitas Data** | Pilih baris audit berdasarkan ID sesi live atau awalan `backfill-7d`. Bandingkan jumlah disisipkan dan tertangkap untuk setiap kategori, dengan satuan yang ditampilkan. Nilai kosong pada kategori yang tidak diukur berbeda dari hitungan nol. Angka audit mengikuti batch ETL terakhir. |
| 6 | **Airflow → DAGs** | Tunjukkan bahwa ETL berjalan terjadwal serta buka log yang membuktikan telemetri sudah masuk ke MongoDB, pembersihan sudah berjalan dan warehouse mencakup tujuh hari. Langkah rinci ada di bawah. |

### Memeriksa dan menjalankan DAG

1. Pada **DAGs**, buka **pid2b_etl**. Periksa sakelar DAG aktif dan jadwal `@hourly`. Dalam **Grid**, pilih run dengan ID berawalan `scheduled__` untuk menunjukkan pekerjaan yang dibuat scheduler. Run manual memiliki awalan `manual__`. DAG memakai `catchup=False`; riwayat sintetis tujuh hari berasal dari backfill.
2. Pilih kotak task pada kolom run, lalu buka **Logs**. Urutannya **check_sources → batch_etl → verify_warehouse**. Log pertama memuat jumlah dokumen mentah, log ETL memuat jumlah fakta dan audit DQ per sesi, dan log verifikasi memuat hitungan tabel serta hasil pemeriksaan cakupan. Baca status run dan task: `queued` menunggu, `running` berjalan, `success` selesai, `up_for_retry` menunggu percobaan ulang, dan `failed` memerlukan pemeriksaan log task yang gagal.
3. Untuk memperbarui angka historis setelah beberapa siklus live, klik tombol putar **Trigger DAG** pada **pid2b_etl**. Pilih run manual terbaru dan tunggu ketiga task sukses. Kembali ke dashboard untuk memeriksa angka audit dan downtime.
4. **pid2b_backfill_7d** dipicu manual bila ingin membuat ulang riwayat sintetis. DAG menjalankan **backfill_7d → batch_etl_after_backfill → verify_warehouse**. Generator mengganti dokumen raw backfill sebelumnya dan membuat ID sesi baru. Gunakan **pid2b_etl** bila hanya ingin mengolah data yang sudah ada.

Tanpa membuka browser, status run terakhir juga dapat dilihat dengan:

```sh
docker compose exec airflow airflow dags list-runs -d pid2b_etl -o plain
```

## Uji skenario

Bagian ini berisi langkah untuk membuktikan setiap kriteria penerimaan secara manual. Setiap skenario bisa dijalankan terpisah pada stack yang sedang berjalan. Contoh query MySQL di bawah memakai kredensial bawaan; sesuaikan jika `.env` diubah.

Agar perintah lebih pendek, Anda bisa membuka shell MySQL sekali lalu menempelkan query satu per satu:

```sh
docker compose exec mysql mysql -upid2b_user -pchange_me_mysql_user pid2b_dw
```

Ketik `exit` untuk keluar.

### Skenario 1 — Alur data simulator sampai dashboard

Tujuan: membuktikan satu pesan berjalan melewati setiap komponen core stack.

| Tahap | Perintah | Hasil yang diharapkan |
|---|---|---|
| Simulator → MQTT | `docker compose exec mqtt mosquitto_sub -t "pid/2b/telemetry/#" -C 3 -v` | Tiga pesan JSON dengan field `device_id`, `device_type`, `machine_id`, `timestamp`, `data`. |
| MQTT → Kafka | `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic pump.telemetry.raw --max-messages 3` | Pesan yang sama bentuknya, kini dari topik Kafka. |
| Kafka → MongoDB | `docker compose exec mongodb mongosh --quiet pid2b_raw --eval "db.telemetry.countDocuments()"` (jalankan dua kali) | Jumlah dokumen bertambah ±20 per detik. |
| Kafka → Spark → MySQL | Query `stream_window_metrics` di [Memastikan sistem sudah siap](#memastikan-sistem-sudah-siap) | Baris jendela `1m` dan `10m` per pompa untuk menit-menit terakhir. |
| MySQL → Dashboard | Buka http://localhost:5000 bagian **Streaming & Alert** | Angka sama dengan hasil query. |

Untuk penelusuran otomatis per pesan individual (ID pesan yang sama di MQTT, Kafka dan MongoDB), jalankan [`scripts/verify.sh`](#scripts--verifikasi-end-to-end-pada-stack-yang-berjalan).

### Skenario 2 — Tantangan signature live (dry-run, kavitasi, downtime)

Tujuan: membuktikan deteksi signature bekerja secara real-time. Simulator profil `demo` mengulang satu putaran 20 detik (lihat [Satu putaran demo live](#satu-putaran-demo-live)), jadi setiap gangguan muncul berulang tanpa perlu dipicu manual.

1. Pastikan simulator sudah berjalan minimal 2 menit.
2. Jalankan query berikut:

   ```sql
   SELECT machine_id, failure_code, COUNT(*) AS jumlah, MAX(detected_at) AS terakhir
   FROM fact_alert
   WHERE source = 'stream' AND detected_at > UTC_TIMESTAMP() - INTERVAL 10 MINUTE
   GROUP BY machine_id, failure_code
   ORDER BY machine_id, failure_code;
   ```

3. Hasil yang diharapkan:

   | Pompa | Kode alert yang harus muncul | Arti |
   |---|---|---|
   | PUMP-01, PUMP-05 | *(tidak ada)* | Pompa sehat sebagai pembanding. |
   | PUMP-02 | `DRY_RUN`, `CRITICAL_CURRENT` | Motor RUN tetapi debit ≈ 0 dan arus turun; kemudian arus > 60 A. |
   | PUMP-03 | `CAVITATION`, `CRITICAL_TEMP` | Tekanan hisap < 0,5 bar dengan fluktuasi debit tinggi; kemudian suhu motor > 80 °C. |
   | PUMP-04 | `CRITICAL_PRESSURE` | Tekanan buang > 6 bar. Downtime tak terencana PUMP-04 dicatat di `fact_downtime_event` setelah ETL (Skenario 3). |

4. Cocokkan dengan dashboard bagian **Streaming & Alert**. Kolom detail pemicu menunjukkan nilai yang menyebabkan alert.

Untuk melihat perilaku tanpa gangguan, jalankan simulator dengan profil normal. Setelah beberapa menit, alert baru tidak boleh muncul lagi:

```sh
# PowerShell
$env:SIM_PROFILE="normal"; docker compose up -d --no-deps simulator
# Git Bash / Linux / macOS
SIM_PROFILE=normal docker compose up -d --no-deps simulator
```

Kembalikan dengan menjalankan perintah yang sama memakai nilai `demo`, atau tutup terminal lalu jalankan `docker compose up -d --no-deps simulator` dari terminal baru.

### Skenario 3 — Riwayat tujuh hari: downtime dan availability

Tujuan: membuktikan warehouse dapat menjawab "pompa mana dengan downtime terbanyak" dan "tren availability per hari" (kriteria penerimaan 3).

Peringkat downtime tak terencana:

```sql
SELECT machine_id, ROUND(SUM(duration_seconds)/60) AS menit_down, COUNT(*) AS episode
FROM fact_downtime_event
WHERE downtime_type = 'unplanned'
GROUP BY machine_id
ORDER BY menit_down DESC;
```

Hasil yang diharapkan: **PUMP-04** di urutan teratas, diikuti **PUMP-02** (±90 menit dari skenario dry-run hari ke-4). PUMP-01, PUMP-03 dan PUMP-05 tidak muncul atau bernilai sangat kecil.

Hari dengan availability terendah:

```sql
SELECT date_wib, machine_id, availability_pct, run_seconds, unplanned_down_seconds
FROM fact_machine_daily
ORDER BY availability_pct ASC
LIMIT 10;
```

Hasil yang diharapkan: baris teratas milik PUMP-04 dan PUMP-02 pada hari-hari gangguan yang dijelaskan di [Riwayat tujuh hari](#riwayat-tujuh-hari-dan-availability). Bandingkan dengan grafik di dashboard bagian **Historis WIB & Peringkat**.

### Skenario 4 — Data kotor: disisipkan vs tertangkap

Tujuan: membuktikan setiap jenis data kotor terdeteksi dan jumlahnya dilaporkan (kriteria penerimaan 4).

1. Lihat audit terakhir:

   ```sql
   SELECT batch_run_time, scope_run_id,
          missing_injected, missing_fixed,
          out_of_range_injected, out_of_range_fixed,
          inconsistent_format_injected, inconsistent_format_fixed,
          duplicate_injected, duplicate_dropped,
          stuck_sensor_flagged
   FROM dq_audit_log
   ORDER BY id DESC
   LIMIT 5;
   ```

   Baris dengan `scope_run_id` berawalan `backfill-7d` harus memiliki pasangan `*_injected` dan `*_fixed`/`*_dropped` yang sama. Baris sesi live bisa berisi `NULL` pada kolom `*_injected` sebelum audit injeksi simulator terbaca oleh ETL.

2. Naikkan injeksi agar efeknya jelas. Buat `.env` dari `.env.example` bila belum ada, lalu ubah:

   ```ini
   DIRTY_MISSING_PCT=20
   DIRTY_OUT_OF_RANGE_PCT=20
   DIRTY_FORMAT_PCT=20
   ```

3. Terapkan ke simulator saja: `docker compose up -d --no-deps simulator`.
4. Tunggu 2–3 menit, lalu picu **pid2b_etl** di Airflow (tombol **Trigger DAG**) dan tunggu ketiga task sukses.
5. Ulangi query langkah 1. Baris sesi baru harus menunjukkan angka tertangkap yang jauh lebih besar. Bandingkan juga dengan dashboard bagian **Audit Kualitas Data**.
6. Kembalikan nilai ke default (`2`, `1`, `2`) lalu ulangi langkah 3.

Rincian setiap jenis injeksi dan cara penanganannya ada di [Mengubah data kotor](#mengubah-data-kotor-opsional).

### Skenario 5 — Ketahanan saat layanan dimulai ulang

Tujuan: membuktikan pipeline pulih sendiri setelah komponen mati, tanpa kehilangan atau menggandakan data.

```sh
docker compose restart kafka-mongo-writer
docker compose restart spark-streaming
```

Setelah ±1 menit, ulangi pemeriksaan MongoDB dan `stream_window_metrics` di [Memastikan sistem sudah siap](#memastikan-sistem-sudah-siap). Jumlah dokumen harus terus naik dan jendela baru harus muncul. Writer melanjutkan dari offset Kafka terakhir, dan Spark melanjutkan dari checkpoint di volume `spark_checkpoints`.

### Skenario 6 — Pengujian otomatis

Untuk pengujian tanpa langkah manual, lihat [Folder `scripts/` dan `tests/`](#folder-scripts-dan-tests). Ringkasnya:

```sh
# Unit test (±5 detik, tidak mengubah data)
docker compose run --rm --no-deps -v "${PWD}:/app" -e PYTHONPYCACHEPREFIX=/tmp/pyc mqtt-kafka-bridge python -m unittest discover -s tests -v

# Verifikasi end-to-end (beberapa menit, menulis data uji) — Git Bash / Linux / macOS
sh scripts/verify.sh
```

## Arsitektur dan alur data

```mermaid
flowchart LR
    S[Simulator Python] --> M[MQTT Mosquitto] --> B[Bridge] --> K[Kafka]
    K --> W[Raw writer] --> R[(MongoDB)]
    K --> P[Spark Structured Streaming] --> D[(MySQL warehouse)]
    I[warehouse-init] --> R
    I --> D
    A[Airflow] --> E[ETL Pandas dan DQ]
    R --> E
    T[(Master data MySQL)] --> E
    T --> P
    E --> D
    D --> F[Dashboard Flask]
    T --> F
```

| Layanan Compose | Fungsi |
|---|---|
| `simulator` | Membuat pembacaan dan audit injeksi. Menerbitkan JSON ke `pid/2b/telemetry/<machine_id>/<device_id>`. |
| `mqtt`, `mqtt-kafka-bridge` | Mosquitto menerima publikasi perangkat. Bridge berlangganan telemetri dan meneruskannya ke topik Kafka `pump.telemetry.raw`. |
| `kafka` | Menyimpan stream yang dibaca secara independen oleh Spark dan raw writer. Volume Kafka menyimpan log, metadata topik dan offset. |
| `kafka-mongo-writer`, `mongodb` | Writer menyimpan payload mentah beserta identitas record Kafka di `pid2b_raw.telemetry`. Pembacaan ulang offset yang sama pada generasi topik yang sama bersifat idempoten. Pengiriman ulang pada offset berbeda tetap tersedia untuk audit. |
| `spark-streaming` | Memvalidasi nilai sebelum agregasi, menghitung KPI jendela dan menghubungkan sensor per pompa, sesi dan tick untuk mendeteksi episode gangguan. Menulis hasil live ke MySQL. |
| `mysql` | Menyimpan inventaris, ambang deteksi, dimensi, fakta, metrik jendela dan audit pada basis data bawaan `pid2b_dw`. |
| `warehouse-init` | Menjalankan generator riwayat tujuh hari dan batch ETL saat startup. |
| `airflow` | Menjalankan scheduler dan webserver. Task ETL menggunakan Pandas serta aturan DQ untuk mengolah data mentah dan memuat fakta historis. |
| `dashboard` | Aplikasi Flask membaca MySQL untuk menyajikan tampilan pemantauan, histori, master dan audit. Pemeriksaan layanan tersedia di `/health`, dan ringkasan JSON di `/api/overview?days=7`. |

## Perangkat, pesan dan aturan operasi

Setiap pompa dari `PUMP-01` sampai `PUMP-05` memiliki empat perangkat berikut. Satu motor mengirim arus, suhu dan status dalam satu pesan. Totalnya sepuluh sensor tekanan, lima flowmeter dan lima motor, dengan target 20 pesan/detik.

| Akhiran ID / tipe perangkat | Field | Rentang normal acuan Topik 2B | Batas fisik yang diterima implementasi |
|---|---|---|---|
| `-PS` / `pressure_suction` | `suction_bar` | 0,5–2 bar | 0–5 bar |
| `-PD` / `pressure_discharge` | `discharge_bar` | 3–6 bar | 0–10 bar |
| `-FLOW` / `flowmeter` | `flow_m3h` | 50–300 m³/jam | 0–350 m³/jam |
| `-MOTOR` / `motor` | `current_a`, `motor_temp_c`, `status` | 20–60 A, 30–80 °C | 0–120 A, 0–150 °C. Motor menyertakan `downtime_type` pada skenario berhenti. |

Contoh bentuk pesan motor (nilai ilustratif). Keempat perangkat satu pompa berbagi `tick_id` dan waktu UTC dalam satu langkah. `run_id` membedakan sesi, dan `event_id` menggabungkan sesi, perangkat dan tick untuk mengenali duplikat.

```json
{
  "run_id": "a34539a1-a772-4cb6-93a7-6eb54b7d2d96",
  "event_id": "a34539a1-a772-4cb6-93a7-6eb54b7d2d96:PUMP-02-MOTOR:15",
  "tick_id": 15,
  "machine_id": "PUMP-02",
  "device_id": "PUMP-02-MOTOR",
  "device_type": "motor",
  "timestamp": "2026-12-06T02:20:15.000Z",
  "data": {"current_a": 65.48, "motor_temp_c": 49.52, "status": "RUN"}
}
```

### Satu putaran demo live

Profil bawaan `demo` mengulang 20 tick, satu tick per detik simulasi. Fase dihitung dari `tick_id % 20`. Pada fase 0–5, 14 dan 18–19 semua pompa kembali beroperasi normal. `PUMP-01` dan `PUMP-05` menjadi pembanding sehat pada semua fase.

| Pompa | Fase 6–13 | Fase 15–17 |
|---|---|---|
| PUMP-02 | **DRY_RUN** ketika motor `RUN`, debit < 1 m³/jam dan arus < 15 A selama tiga tick berturut-turut. Waktu kejadian merujuk awal episode, konfirmasi muncul pada tick ketiga jika semua pembacaan tersedia. | **CRITICAL_CURRENT** saat arus > 60 A. |
| PUMP-03 | **CAVITATION** ketika tekanan hisap < 0,5 bar sepanjang empat tick dan simpangan baku populasi debit > 30 m³/jam pada jendela tersebut. | **CRITICAL_TEMP** saat suhu motor > 80 °C. |
| PUMP-04 | **DOWN tak terencana**. Debit dan arus nol. Periksa episode pada rincian downtime sesudah ETL. | **CRITICAL_PRESSURE** saat tekanan buang > 6 bar. Master mengklasifikasikan kode ini dengan severity `WARNING`. |

Alert mewakili episode. Jumlahnya bergantung pada durasi pengamatan, kelengkapan pembacaan dan waktu pemrosesan. Arus sekitar 65 A, suhu sekitar 85 °C, dan tekanan buang sekitar 7 bar tetap berada dalam batas fisik sehingga dapat memicu alert. Sebaliknya, debit live hasil injeksi 99999 m³/jam melewati batas fisik dan dikeluarkan dari agregasi. Profil opsional `SIM_PROFILE=normal` melewati fase gangguan demo; persentase injeksi diatur tersendiri.

### Riwayat tujuh hari dan availability

Backfill mengambil sampel tiap lima menit. Pada hari ke-2 dan ke-5, PUMP-03 mengalami kavitasi selama dua jam. Pada hari ke-4, PUMP-02 mengalami dry-run satu jam lalu berhenti tanpa rencana 90 menit. PUMP-04 memiliki pemeliharaan terencana satu jam pada hari pertama, downtime tak terencana dua jam pada hari ke-3, episode lain melintasi 23.45–00.30 WIB, serta flowmeter macet selama satu jam pada hari ke-6.

**Availability harian (%) = 100 × detik RUN / (detik RUN + detik DOWN tak terencana).** Contohnya, 8 detik RUN dan 5 detik DOWN tak terencana memberi 61,54%. Durasi terencana dikeluarkan dari penyebut. Penyebut nol menghasilkan nilai kosong. Sistem membatasi kontribusi interval saat telemetri terputus dan membagi durasi pada batas hari WIB (UTC+7). Gunakan rincian durasi untuk menjelaskan perubahan grafik availability.

### Star schema MySQL

| Tabel | Butir data dan kegunaan |
|---|---|
| `dim_machine`, `dim_sensor` | Identitas pompa, lokasi, tipe, data pemasangan/servis serta hubungan perangkat dengan pompa, satuan dan batas fisiknya. |
| `dim_time`, `dim_failure_type` | Kunci waktu, tanggal/jam UTC dan WIB untuk pengelompokan; kamus kode gangguan, tingkat keparahan dan rekomendasi tindakan. |
| `fact_machine_hourly`, `fact_machine_daily` | Ringkasan per pompa per jam dan per hari WIB, termasuk debit, arus, durasi operasi dan availability. |
| `fact_alert` | Satu episode alert dengan ID pompa, kode gangguan, waktu kejadian/deteksi, sumber dan kunci episode. |
| `fact_downtime_event` | Interval berhenti per pompa, kode/jenis downtime dan durasi. Dipakai untuk peringkat serta penelusuran episode. |
| `master_thresholds`, `stream_window_metrics`, `dq_audit_log` | Tabel pendukung untuk aturan aktif, hasil agregasi streaming dan rekonsiliasi data kotor per sesi/batch. |

Definisi kolom, kunci dan isi awal master dapat diperiksa di [skema SQL](src/sql/init.sql).

## Mengubah data kotor (opsional)

Persentase adalah peluang 0–100 pada **pembacaan yang memenuhi syarat**. Contohnya, peluang arus hilang berlaku pada pesan motor. Hasil per sesi dapat berbeda dari persentase terhadap seluruh pesan.

| Injeksi | Simulator live | Backfill tujuh hari | Perlakuan |
|---|---|---|---|
| Arus hilang | `DIRTY_MISSING_PCT=2` | `BACKFILL_MISSING_PCT=0.5` | Tandai nilai hilang; agregasi memakai pembacaan valid. |
| Debit di luar batas | `DIRTY_OUT_OF_RANGE_PCT=1` | `BACKFILL_OUT_OF_RANGE_PCT=0.5` | Tandai dan kosongkan debit di luar batas fisik. Debit nol tetap valid. |
| Format status | `DIRTY_FORMAT_PCT=2` | `BACKFILL_FORMAT_PCT=2.0` | Normalkan variasi huruf/spasi seperti `running` ke `RUN`. |
| Pesan duplikat | Tidak ada pengaturan persentase | `BACKFILL_DUPLICATE_PCT=0.3` | Simpan bukti raw, deduplikasi menurut `event_id` sebelum agregasi batch. |
| Flowmeter macet | Tidak ada pengaturan persentase | Episode tetap pada PUMP-04 | ETL menandai debit normal identik pada sedikitnya enam tick RUN berurutan ketika arus atau tekanan hisap masih berubah. |

1. Dari root proyek, salin [`.env.example`](.env.example) ke `.env` jika belum ada (`Copy-Item .env.example .env` di PowerShell atau `cp .env.example .env` di Linux/macOS). Jika sudah ada, edit file lokal tersebut. Misalnya, ubah `DIRTY_MISSING_PCT=5`. Untuk menonaktifkan injeksi acak live, isi ketiga `DIRTY_*_PCT` dengan `0`.
2. Jalankan `docker compose up -d --no-deps simulator` agar Compose membuat ulang simulator dengan nilai baru. Tunggu beberapa siklus, picu `pid2b_etl`, lalu periksa ID sesi baru pada **Audit Kualitas Data**.
3. Untuk mengubah riwayat backfill pada stack yang sudah berjalan, edit `BACKFILL_*_PCT`, jalankan `docker compose up -d --no-deps airflow`, lalu picu `pid2b_backfill_7d` di Airflow. Ini membuat ulang data raw sintetis historis. Pada instalasi baru, `warehouse-init` membaca nilai tersebut saat startup.
4. Untuk kembali ke default, kembalikan variabel persentase ke angka dalam tabel atau hapus baris override terkait dari `.env` dan lingkungan shell. Ulangi langkah 2 untuk live atau langkah 3 untuk backfill. Pertahankan pengaturan lokal lain yang masih dipakai. Simpan `.env` hanya di komputer lokal.

## Penggunaan memori

Tanpa batas, JVM (Spark, Kafka) dan database (MongoDB, MySQL) mengambil memori sebanyak yang tersedia, sehingga seluruh stack memakai ±5 GB dan gagal di komputer dengan alokasi Docker 4 GB. Setiap layanan karena itu diberi batas di `docker-compose.yml`. Skala data tidak berubah: 20 perangkat, 1 pesan/detik, riwayat tujuh hari.

| Layanan | Pengaturan | Batas (`mem_limit`) | Pemakaian terukur |
|---|---|---|---|
| `spark-streaming` | `--driver-memory 768m`, Spark UI dimatikan | 1280 MB | ±1,1 GB |
| `airflow` | Webserver memakai 1 worker gunicorn (`AIRFLOW__WEBSERVER__WORKERS=1`) | 1536 MB | ±1,1 GB |
| `kafka` | `KAFKA_HEAP_OPTS=-Xmx256m -Xms256m` | 640 MB | ±420 MB |
| `mongodb` | `--wiredTigerCacheSizeGB 0.25` | 512 MB | ±270 MB |
| `mysql` | `--innodb-buffer-pool-size=64M`, `--performance-schema=OFF` | 512 MB | ±180 MB |
| `warehouse-init` | — | 1024 MB | Hanya saat startup |
| `dashboard` | — | 384 MB | ±65 MB |
| `simulator`, `mqtt-kafka-bridge`, `kafka-mongo-writer` | — | 256 MB masing-masing | ±25–30 MB |
| `mqtt` | — | 64 MB | ±6 MB |
| **Total** | | | **±3,2 GB** |

**Konsekuensi optimasi:** Airflow UI (`http://localhost:8080`) menjadi sedikit lebih lambat saat dibuka dan saat berpindah halaman, karena webserver hanya memakai satu worker. Fungsi Airflow tidak berubah: DAG tetap terjadwal dan berjalan normal. Jika komputer memiliki RAM lebih, Airflow dapat dipercepat dengan menaikkan `AIRFLOW__WEBSERVER__WORKERS` di `docker-compose.yml` (misalnya ke `2`), dengan konsekuensi pemakaian memori bertambah sekitar 150 MB per worker.

Jika sebuah layanan mencapai batasnya, hanya layanan itu yang dimatikan dan di-restart otomatis (`restart: unless-stopped`); layanan lain tetap berjalan. Bila Spark berulang kali dimatikan (`OOMKilled=true`), turunkan `--driver-memory` ke `640m` atau naikkan `mem_limit` Spark jika RAM masih cukup.

## Folder `scripts/` dan `tests/`

Kedua folder ini **tidak diperlukan untuk menjalankan sistem**; `docker compose up` sudah cukup. Keduanya ada untuk membuktikan bahwa sistem bekerja sesuai kriteria penerimaan, tanpa harus memeriksa setiap komponen dengan tangan setiap kali kode berubah. Perbedaannya:

| | `tests/` | `scripts/` |
|---|---|---|
| Yang diuji | Logika per fungsi (aturan alert, pembersihan data, availability, dll.) | Sistem utuh yang sedang berjalan di Docker |
| Butuh stack berjalan? | Tidak | Ya |
| Mengubah data? | Tidak | Ya, menulis data uji |
| Durasi | ±5 detik | Beberapa menit |
| Kapan dipakai | Setiap kali mengubah kode di `src/` | Sebelum demo atau pengumpulan, untuk memastikan semuanya tersambung |

Folder `scripts/` juga ikut di-copy ke image aplikasi (lihat `.dockerignore`), sehingga skrip verifikasi bisa dijalankan dari dalam jaringan Docker dan mengakses Kafka, MongoDB dan MySQL dengan nama host internal.

### `tests/` — unit test dan probe integrasi

Jalankan dari root proyek. Perintah ini memakai image aplikasi yang sudah berisi semua dependensi, jadi tidak perlu menginstal Python atau pustaka apa pun di komputer:

```sh
docker compose run --rm --no-deps -v "${PWD}:/app" -e PYTHONPYCACHEPREFIX=/tmp/pyc mqtt-kafka-bridge python -m unittest discover -s tests -v
```

`${PWD}` berlaku di PowerShell, Git Bash, Linux dan macOS. Di Command Prompt (cmd), ganti dengan `%cd%`. Jika Python 3.11+ beserta isi `requirements.txt` sudah terpasang di komputer, perintah alternatifnya adalah `python -m unittest discover -s tests -v`.

Hasil yang diharapkan: `Ran 46 tests ... OK (skipped=4)`. Empat tes yang di-skip memerlukan database QA terisolasi atau image Spark, dan memang dilewati pada kondisi normal.

| Berkas | Yang diuji |
|---|---|
| `test_phase1.py` | Simulator: skema pesan wajib dan siklus 20 tick, seed yang dapat diulang, episode gangguan fisik dan pemulihannya, audit injeksi data kotor, profil `normal`, serta penolakan pengaturan persentase yang tidak valid. |
| `test_ticket01_foundation.py` | Fondasi proyek: `.gitignore` mengecualikan `.env`, virtualenv dan volume; `docker-compose.yml` memuat semua layanan core stack; `init.sql` memuat master data dan relasi star schema; tidak ada kata sandi tertanam di kode. |
| `test_ticket02_streaming_kpi.py` | Normalisasi status (`running` → `RUN`), membedakan debit nol yang valid dari nilai hilang/di luar batas, agregasi jendela yang mengabaikan duplikat dan nilai kotor, total debit stasiun, dan penulisan ulang saat MySQL deadlock. |
| `test_ticket03_realtime_alerts.py` | Deteksi `DRY_RUN`, `CAVITATION` dan alert ambang kritis, termasuk kasus pembacaan tidak lengkap atau tidak berurutan. |
| `test_ticket04_backfill_dq.py` | Backfill: tujuh hari penuh, 20 perangkat, skema sama dengan data live; pembersihan DQ menangkap tepat jumlah yang disisipkan. |
| `test_ticket05_availability_warehouse.py` | Rumus availability, pembagian durasi di batas hari WIB, dan cakupan tujuh hari di warehouse. |
| `test_ticket06_docs_and_hygiene.py` | Semua berkas Python dapat dikompilasi; README, `laporan.md` dan `refleksi/` memuat bagian wajib dari dosen. |
| `test_final_qa_dashboard.py` | Respons dashboard terhadap data warehouse. Di-skip kecuali `MYSQL_DB=pid2b_final_qa`. |

Berkas `verify_*.py`, `verify_*.sh` dan `verify_refresh.mjs` di folder yang sama adalah **probe integrasi khusus** yang dipakai saat pengembangan untuk kasus tepi, misalnya Spark di-restart di tengah episode alert, Kafka dibuat ulang, alert yang melewati tengah malam WIB, dan pemakaian memori ETL. Sebagian besar membuat project Compose terpisah atau membutuhkan topik/database khusus, sehingga tidak perlu dijalankan untuk demo. Petunjuk pemakaiannya tertulis di baris awal setiap berkas.

### `scripts/` — verifikasi end-to-end pada stack yang berjalan

```sh
sh scripts/verify.sh
```

Jalankan dari Git Bash (Windows) atau terminal Linux/macOS, dengan Docker aktif. Skrip ini akan menyalakan stack jika belum berjalan.

> [!CAUTION]
> Skrip ini menghentikan simulator reguler sementara, menyisipkan data kotor 100%, dan me-restart writer. Jangan dijalankan saat demo berlangsung.

| Berkas | Fungsi |
|---|---|
| `verify.sh` | Pengatur urutan pengujian. Memanggil dua skrip Python di bawah di dalam kontainer, lalu mencetak `SEMUA VERIFIKASI SELESAI` jika semua lulus. Berhenti di langkah pertama yang gagal. |
| `verify_phase1.py` | **Fase 1 — ingestion.** Menjalankan simulator bersih lalu kotor, menelusuri pesan yang sama dari MQTT → Kafka → MongoDB, memastikan jumlah data kotor yang tertangkap sama dengan yang disisipkan, dan menguji pengiriman ulang setelah writer di-restart. |
| `verify_e2e.py` | **Pipeline penuh.** Memeriksa DAG `pid2b_etl` terjadwal `@hourly` dan pernah dijalankan scheduler, warehouse mencakup tujuh hari, ETL idempoten (dijalankan dua kali hasilnya sama), Spark menulis jendela dan alert, serta Flask menampilkan angka yang sama dengan warehouse. |

Setiap pemeriksaan mencetak `PASS [...]`. Kegagalan menghentikan skrip dengan pesan yang menunjukkan komponen bermasalah.

## Troubleshooting

| Gejala | Pemeriksaan dan tindakan |
|---|---|
| Build gagal: `failed to resolve source metadata for docker.io/...` atau `connectex: A connection attempt failed` | Koneksi ke Docker Hub terputus. Jika image proyek sudah pernah ter-build (cek `docker images pid2b-*`), jalankan tanpa `--build`: `docker compose up -d`. Jika belum, tarik image yang gagal secara terpisah (misalnya `docker pull apache/airflow:2.10.5`), ulangi beberapa kali, atau pindah jaringan. |
| Docker melaporkan gagal tersambung ke daemon | Nyalakan Docker Desktop dan tunggu Engine siap, atau mulai layanan Docker di Linux. Ulangi `docker info` sebelum menjalankan Compose. |
| `localhost:8080` tidak bisa dibuka padahal kontainer Airflow `Up`, atau halaman Airflow lambat dimuat | Normal untuk proyek ini: Airflow perlu ditunggu beberapa menit dan sengaja dibuat hemat memori (1 worker webserver), sehingga sedikit lebih lambat saat dibuka. Webserver belum siap jika halaman belum terbuka. Jalankan `docker compose logs -f airflow` dan tunggu `Listening at: http://0.0.0.0:8080`. Pada laptop lambat ini bisa 3 menit. Jika `warehouse-init` belum `Exited (0)`, Airflow memang belum dimulai. |
| Sebuah layanan terus `Restarting` atau tiba-tiba hilang | Jalankan `docker inspect <nama-kontainer> --format "{{.State.OOMKilled}}"`. Jika `true`, layanan kehabisan memori; lihat [Penggunaan memori](#penggunaan-memori). Pastikan juga alokasi memori Docker Desktop minimal 4 GB. Jika `false`, baca `docker compose logs --tail 80 <layanan>`. |
| Semua kontainer berhenti bersamaan | Biasanya karena Docker Desktop dihentikan, laptop sleep, atau ada yang menjalankan `docker compose stop`. Jalankan kembali `docker compose up -d`. |
| Port sudah dipakai | Periksa port pada pesan galat dan `docker ps`. Port host bawaan adalah 1883 (MQTT), 9092 (Kafka), 27017 (MongoDB), 3306 (MySQL), 8080 (Airflow), dan 5000 (Flask). Hentikan layanan yang bentrok bila aman (misalnya layanan MySQL/MongoDB lokal di Windows lewat `services.msc`). Khusus Flask, Anda juga bisa mengisi `FLASK_PORT=5001` di `.env`, menjalankan `docker compose up -d dashboard`, lalu membuka port 5001. |
| Streaming kosong walau Spark sudah Up | Jalankan `docker compose logs --tail 80 spark-streaming kafka`. Saat unduhan dependensi pertama, tunggu hingga Spark memulai query. Jika gagal mengunduh, periksa internet/proxy Docker lalu `docker compose restart spark-streaming`. Pastikan simulator dan bridge berjalan. Peringatan `HDFSBackedStateStoreProvider: The state for version ... doesn't exist` setelah restart adalah normal. |
| Dashboard terbuka tetapi angka belum muncul | Periksa `docker compose ps -a` dan `docker compose logs --tail 50 warehouse-init simulator kafka-mongo-writer`. Riwayat memerlukan inisialisasi sukses; debit terbaru memerlukan jendela Spark. Untuk pembaruan batch, periksa log DAG dan filter periode. |
| Dashboard menampilkan gangguan koneksi atau MySQL belum healthy | Baca `docker compose logs --tail 50 mysql dashboard`. Pastikan konfigurasi MySQL cocok dengan akun yang dibuat saat volume pertama diinisialisasi. Mengubah kata sandi di `.env` saja tidak memperbarui akun pada volume lama. Pulihkan konfigurasi yang cocok sebelum mencoba reset. |
| Login Airflow ditolak | Gunakan **admin** / **admin**, atau nilai `AIRFLOW_ADMIN_*` di `.env` bila pernah diubah. User dibuat saat Airflow pertama kali start; mengubah `.env` sesudahnya tidak mengganti kata sandi user yang sudah ada. |
| Log Airflow penuh `SyntaxWarning: invalid escape sequence` | Peringatan dari paket Azure bawaan image Airflow. Tidak berpengaruh; abaikan. |
## Menghentikan atau mengulang demo

Gunakan terminal di root proyek. `docker compose stop` menghentikan layanan. `docker compose down` juga menghapus kontainer dan jaringan proyek sambil mempertahankan volume bernama, termasuk MySQL, MongoDB, Kafka dan checkpoint Spark. Jalankan kembali dengan `docker compose up -d`. Pekerjaan inisialisasi dapat menjalankan backfill lagi ketika stack dibuat kembali.

**Reset penuh menghapus data dalam volume proyek**, termasuk riwayat basis data, log Kafka dan checkpoint Spark. Gunakan hanya jika data demo lama boleh hilang:

```sh
docker compose down -v
docker compose up -d
```

Perintah kedua membuat volume baru dan membangun kembali riwayat sintetis tujuh hari. Image tidak perlu di-build ulang.

## Struktur repositori

```text
PID-C-002/
├── README.md, laporan.md, requirements.txt
├── docker-compose.yml, .env.example
├── .dockerignore, .gitignore, .gitattributes
├── refleksi/                  Berkas refleksi anggota
├── scripts/                   Verifikasi end-to-end: verify.sh, verify_phase1.py, verify_e2e.py
├── tests/                     Unit test (test_*.py) dan probe integrasi khusus (verify_*)
└── src/
    ├── Dockerfile, Dockerfile.airflow, Dockerfile.spark
    ├── model.py, simulator.py, transport.py, bridge.py, writer.py
    ├── spark_streaming.py, streaming_rules.py
    ├── backfill_7d.py, batch_etl.py, dq_cleaning.py, availability.py, config.py
    ├── dashboard.py
    ├── dags/pid2b_etl.py      DAG terjadwal dan DAG backfill
    ├── sql/init.sql           Skema dan master data
    ├── templates/index.html
    └── static/                CSS, navigasi dashboard dan pembaruan otomatis
```
