# PID-C-002 · Stasiun Pompa Air

**Proyek akhir mata kuliah Pemrosesan Dan Infrastruktur Data, Topik 2B (Industrial Predictive Maintenance).** Lima pompa distribusi air bersih menghasilkan telemetri dari 20 perangkat virtual. Sistem lokal ini menjawab tiga pertanyaan: apakah pompa yang sedang berjalan kehilangan aliran atau mengalami kavitasi, berapa debit stasiun saat ini, dan pompa mana yang paling lama berhenti tanpa rencana selama periode pengamatan?

Simulator mengirim pembacaan langsung setiap detik. Saat instalasi pertama, sistem juga membuat riwayat sintetis tujuh hari agar downtime, availability harian WIB dan kualitas data dapat diperiksa pada sesi demo yang sama. Seluruh komponen berjalan di Docker.

## Quick Start

1. Siapkan Git dan Docker Desktop dengan **Linux containers**, atau Docker Engine dengan plugin Docker Compose v2 di Linux. Jalankan Docker. Dari terminal, periksa `git --version`, `docker info` dan `docker compose version`. Perintah kedua harus menampilkan bagian **Server**. Sediakan koneksi internet untuk image, dependensi build dan konektor Spark–Kafka saat pertama digunakan.
2. Ambil branch final **main** dan masuk ke folder yang memuat `docker-compose.yml`.

   ```sh
   git clone --branch main https://github.com/mcbintang/PID-C-002.git
   cd PID-C-002
   ```

3. Jalankan dari folder tersebut. Docker Compose sudah memiliki nilai bawaan untuk semua layanan. Anda dapat melewati pembuatan `.env` maupun instalasi Python di komputer.

   ```sh
   docker compose up --build -d
   ```

4. Biarkan terminal terbuka. Dari terminal kedua di folder yang sama, jalankan `docker compose ps -a`. Broker, basis data, bridge, writer, simulator, Spark, Airflow dan dashboard harus berjalan. Layanan yang memiliki health check akan menunjukkan `healthy`. **`warehouse-init  Exited (0)` berarti berhasil**: pekerjaan sekali jalan ini selesai mengisi MongoDB dan memuat warehouse. Airflow menunggu pekerjaan itu selesai sebelum mulai. Pada startup pertama, Spark masih dapat mengunduh konektor setelah kontainernya berstatus `Up`.
5. Buka dua antarmuka berikut.

| Antarmuka | Alamat lokal | Tanda siap |
|---|---|---|
| Dashboard Flask | [localhost:5000](http://localhost:5000) | Langsung terbuka. Inventaris menampilkan lima pompa dan 20 perangkat. Riwayat muncul setelah ETL dan metrik live setelah Spark memproses jendela. |
| Apache Airflow | [localhost:8080](http://localhost:8080) | Masuk dengan pengguna **admin** dan kata sandi **admin**. Daftar DAG memuat `pid2b_etl` dan `pid2b_backfill_7d`. |

## Demonstrasi melalui dashboard dan Airflow

Mulai dari dashboard. Pilih **7 Hari WIB** untuk membandingkan periode terkini atau **Semua Data** untuk melihat seluruh riwayat yang tersedia. Saat tab terlihat, halaman mengambil pembaruan setiap tiga detik. Tombol mode tampilan mengubah tema. Pada layar kecil, buka menu navigasi untuk berpindah bagian.

| Urutan | Buka | Apa yang ditunjukkan kepada penguji |
|---|---|---|
| 1 | **Ringkasan** | Tunjukkan inventaris, jumlah alert unik, total downtime tak terencana, rata-rata availability dan cakupan hari. Total debit stasiun menjumlahkan rata-rata debit pompa yang valid pada jendela satu menit terbaru. Baca juga cakupannya: **Parsial** berarti baru sebagian pompa menyumbang nilai, **Lengkap** berarti seluruh pompa tercakup. Debit nol saat pompa berhenti adalah nilai valid. |
| 2 | **Master Data & Ambang** | Cocokkan ID pompa dengan lokasi, tipe, kapasitas nominal dan jadwal servis. Tabel ambang menampilkan aturan MySQL yang dipakai untuk membaca kejadian pada bagian berikutnya. |
| 3 | **Streaming & Alert** | Bandingkan baris jendela 1 dan 10 menit, arus rata-rata/maksimum, tekanan hisap dan debit. Di daftar alert, baca mesin, kode, sumber, waktu kejadian, waktu deteksi (UTC) dan detail pemicu. Cari sumber `stream` serta pasangan pompa/kode pada tabel skenario di bawah. Beri waktu beberapa siklus dan pemrosesan Spark. Sumber `batch` menunjukkan hasil pengolahan historis. |
| 4 | **Historis WIB & Peringkat** | Lihat pompa dengan menit downtime tak terencana dan jumlah alert tertinggi pada periode pilihan. Bandingkan grafik availability dan debit harian. Buka tab rincian harian untuk melihat durasi per pompa, lalu tab downtime untuk memeriksa waktu mulai, selesai, jenis dan durasi episode. Bandingkan PUMP-02 dan PUMP-04 dengan pompa sehat. |
| 5 | **Audit Kualitas Data** | Pilih baris audit berdasarkan ID sesi live atau awalan `backfill-7d`. Bandingkan jumlah disisipkan dan tertangkap untuk setiap kategori, dengan satuan yang ditampilkan. Nilai kosong pada kategori yang tidak diukur berbeda dari hitungan nol. Angka audit mengikuti batch ETL terakhir. |
| 6 | **Airflow → DAGs** | Tunjukkan bahwa ETL berjalan terjadwal serta buka log yang membuktikan telemetri sudah masuk ke MongoDB, pembersihan sudah berjalan dan warehouse mencakup tujuh hari. Langkah rinci ada di bawah. |

Untuk mendemonstrasikan alur normal, cukup buka kedua antarmuka. Dashboard memperlihatkan keluaran Spark dan warehouse. Untuk membuktikan kesamaan pesan individual pada MQTT, Kafka dan MongoDB, tersedia pengujian developer pada akhir panduan.

### Memeriksa dan menjalankan DAG

1. Pada **DAGs**, buka **pid2b_etl**. Periksa sakelar DAG aktif dan jadwal `@hourly`. Dalam **Grid**, pilih run dengan ID berawalan `scheduled__` untuk menunjukkan pekerjaan yang dibuat scheduler. Run manual memiliki awalan `manual__`. DAG memakai `catchup=False`; riwayat sintetis tujuh hari berasal dari backfill.
2. Pilih kotak task pada kolom run, lalu buka **Logs**. Urutannya **check_sources → batch_etl → verify_warehouse**. Log pertama memuat jumlah dokumen mentah, log ETL memuat jumlah fakta dan audit DQ per sesi, dan log verifikasi memuat hitungan tabel serta hasil pemeriksaan cakupan. Baca status run dan task: `queued` menunggu, `running` berjalan, `success` selesai, `up_for_retry` menunggu percobaan ulang, dan `failed` memerlukan pemeriksaan log task yang gagal.
3. Untuk memperbarui angka historis setelah beberapa siklus live, klik tombol putar **Trigger DAG** pada **pid2b_etl**. Pilih run manual terbaru dan tunggu ketiga task sukses. Kembali ke dashboard untuk memeriksa angka audit dan downtime.
4. **pid2b_backfill_7d** dipicu manual bila ingin membuat ulang riwayat sintetis. DAG menjalankan **backfill_7d → batch_etl_after_backfill → verify_warehouse**. Generator mengganti dokumen raw backfill sebelumnya dan membuat ID sesi baru. Gunakan **pid2b_etl** bila hanya ingin mengolah data yang sudah ada.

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

## Troubleshooting

| Gejala | Pemeriksaan dan tindakan |
|---|---|
| Docker melaporkan gagal tersambung ke daemon | Nyalakan Docker Desktop dan tunggu Engine siap, atau mulai layanan Docker di Linux. Ulangi `docker info` sebelum menjalankan Compose. |
| Port sudah dipakai | Periksa port pada pesan galat dan `docker ps`. Port host bawaan adalah 1883 (MQTT), 9092 (Kafka), 27017 (MongoDB), 3306 (MySQL), 8080 (Airflow), dan 5000 (Flask). Hentikan layanan yang bentrok bila aman. Khusus Flask, Anda juga bisa mengisi `FLASK_PORT=5001` di `.env`, menjalankan `docker compose up -d dashboard`, lalu membuka port 5001. |
| Streaming kosong walau Spark sudah Up | Jalankan `docker compose logs --tail 80 spark-streaming kafka`. Saat unduhan dependensi pertama, tunggu hingga Spark memulai query. Jika gagal mengunduh, periksa internet/proxy Docker lalu mulai ulang Spark. Pastikan simulator dan bridge berjalan. |
| Dashboard terbuka tetapi angka belum muncul | Periksa `docker compose ps -a` dan `docker compose logs --tail 50 warehouse-init simulator kafka-mongo-writer`. Riwayat memerlukan inisialisasi sukses; debit terbaru memerlukan jendela Spark. Untuk pembaruan batch, periksa log DAG dan filter periode. |
| Dashboard menampilkan gangguan koneksi atau MySQL belum healthy | Baca `docker compose logs --tail 50 mysql dashboard`. Pastikan konfigurasi MySQL cocok dengan akun yang dibuat saat volume pertama diinisialisasi. Mengubah kata sandi di `.env` saja tidak memperbarui akun pada volume lama. Pulihkan konfigurasi yang cocok sebelum mencoba reset. |
| Login Airflow belum tersedia | Pastikan `warehouse-init` selesai dengan kode 0, lalu periksa `docker compose logs --tail 50 airflow`. Tunggu migrasi metadata, scheduler, dan webserver. Gunakan kredensial lokal yang berlaku jika default pernah diubah. |

## Menghentikan atau mengulang demo

Gunakan terminal kedua di root proyek. `docker compose stop` menghentikan layanan. `docker compose down` juga menghapus kontainer dan jaringan proyek sambil mempertahankan volume bernama, termasuk MySQL, MongoDB, Kafka dan checkpoint Spark. Jalankan kembali dengan `docker compose up`. Pekerjaan inisialisasi dapat menjalankan backfill lagi ketika stack dibuat kembali.

**Reset penuh menghapus data dalam volume proyek**, termasuk riwayat basis data, log Kafka dan checkpoint Spark. Gunakan hanya jika data demo lama boleh hilang. Jalankan `docker compose down -v`, lalu `docker compose up` untuk membuat volume baru dan membangun kembali riwayat sintetis.

## Pengujian developer (opsional)

- **Regresi Python.** Dari root proyek, jalankan `python3 -m unittest discover -s tests -v` (Windows: `py -m unittest discover -s tests -v`). Suite menguji skema, skenario simulator, aturan alert, KPI, pembersihan data, availability dan dashboard. Tes yang memerlukan image Spark atau database QA terisolasi dapat menampilkan `skipped` pada host biasa.
- **Pengujian aktif end-to-end.** Dari shell POSIX atau Git Bash dengan Docker aktif, jalankan `sh scripts/verify.sh` pada stack demo yang boleh diinterupsi. Skrip membangun/menyalakan layanan, menghentikan simulator reguler sementara, menjalankan simulator uji bersih dan kotor, menelusuri pesan MQTT → Kafka → MongoDB, me-restart writer dan mengirim ulang pesan. Tahap berikutnya memeriksa DAG terjadwal, menjalankan ulang ETL untuk idempotensi, serta membandingkan hasil Spark, warehouse dan Flask. Pengujian menulis data dan dapat mengubah hitungan dashboard. Untuk observasi biasa gunakan dua UI dan `docker compose ps -a`.

## Struktur repositori

```text
PID-C-002/
├── README.md, laporan.md, requirements.txt
├── docker-compose.yml, .env.example
├── .dockerignore, .gitignore, .gitattributes
├── refleksi/                  Berkas refleksi anggota
├── scripts/                   verify.sh, verify_phase1.py, verify_e2e.py
├── tests/                     Suite unittest dan probe integrasi khusus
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
