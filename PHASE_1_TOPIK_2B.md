# PHASE 1 — Simulator, MQTT → Kafka → MongoDB

> **Proyek:** PID — Industrial Predictive Maintenance, Varian 2B: Stasiun Pompa Air  
> **Status:** Fase 1 lulus acceptance test Docker lokal pada 23 November 2026. Bukti, perintah dan batas pengujian tercatat di [HANDOFF_PHASE_1.md](HANDOFF_PHASE_1.md).  
> **Target:** Membangun sumber data sensor dan jalur ingestion yang benar-benar berjalan di Docker Compose.  
> **Sumber ketentuan:** `README.md`, `TOPIK-2.md`, `RUBRIK.md`, dan deskripsi tugas BRONE.  
> **Batas fase:** Ini **bukan** proyek final. Spark Structured Streaming, MySQL master data, Airflow/Pandas, data warehouse, dashboard, dan laporan akhir dikerjakan pada fase berikutnya.

## 1. Tujuan dan bukti dari dokumen dosen

Fase ini menangani fondasi arsitektur berikut:

```text
Python simulator (20 perangkat)
     │ JSON, ~1 pesan/detik/perangkat
     ▼
MQTT broker
     │
     ▼
MQTT-to-Kafka bridge
     │
     ▼
Kafka topic: pump.telemetry.raw
     │
     ▼
Kafka-to-MongoDB writer
     │
     ▼
MongoDB: pid2b_raw.telemetry
```

Ketentuan langsung dari sumber:

- `README.md` — "Simulator: Python, publish JSON ke MQTT, menyisipkan data kotor"; "Ingestion: MQTT → Kafka (bridge)"; "Raw storage: MongoDB menyimpan pesan mentah".
- `README.md` — minimal **20 perangkat**, laju sekitar **1 pesan per detik per perangkat**, dan minimal **3 jenis data kotor** dengan persentase yang dapat diatur.
- `TOPIK-2.md`, Varian B — minimal **10 sensor tekanan** (hisap dan buang), **5 flowmeter**, **5 perangkat motor pompa**.
- `TOPIK-2.md` — field pesan `device_id`, `device_type`, `machine_id`, `timestamp`, dan `data` wajib ada.
- `TOPIK-2.md` — kasus domain yang wajib didukung pada proyek final: *dry-run*, kavitasi, dan availability harian. Simulator fase ini harus menghasilkan pola sensor yang membuat deteksi itu mungkin pada fase 2.
- `RUBRIK.md` — core stack harus berjalan dengan Docker Compose dan dapat diulang pada komputer lain.

**Catatan scope:** Checkpoint W3 resmi dosen juga mensyaratkan agregasi Spark. Karena proyek ini sengaja dibagi menjadi tiga fase implementasi, **fase 1 saja belum memenuhi Checkpoint W3**. Spark Structured Streaming menjadi prioritas pertama fase 2, sebelum W3, untuk agregasi arus per pompa pada window 1 dan 10 menit.

## 2. Keputusan desain minimum (pilihan implementasi, bukan kutipan dosen)

Gunakan desain **5 pompa × 4 perangkat = tepat 20 perangkat** agar memenuhi jumlah perangkat minimum tanpa kompleksitas berlebih.

| Pompa | Perangkat | Device ID contoh | Field `data` |
|---|---|---|---|
| PUMP-01 s.d. PUMP-05 | Tekanan hisap | `PUMP-01-PS` | `suction_bar` |
| PUMP-01 s.d. PUMP-05 | Tekanan buang | `PUMP-01-PD` | `discharge_bar` |
| PUMP-01 s.d. PUMP-05 | Flowmeter | `PUMP-01-FLOW` | `flow_m3h` |
| PUMP-01 s.d. PUMP-05 | Monitoring motor | `PUMP-01-MOTOR` | `current_a`, `motor_temp_c`, `status`; opsional `downtime_type` ketika `DOWN` |

Jumlah perangkat: 5 tekanan hisap + 5 tekanan buang + 5 flowmeter + 5 motor = **20**.

Rentang **normal** yang dituliskan pada `TOPIK-2.md`:

- `suction_bar`: **0.5–2** bar.
- `discharge_bar`: **3–6** bar.
- `flow_m3h`: **50–300** m³/jam.
- `current_a`: **20–60** A.
- `motor_temp_c`: **30–80** °C.

**Pembedaan penting:** pembacaan valid saat pompa *gagal* dapat berada di luar rentang **normal**, tanpa otomatis menjadi *data kotor*. Contoh `flow_m3h ≈ 0` saat dry-run adalah anomali operasi yang disengaja. Sedangkan `flow_m3h = 99999` yang disisipkan injektor kualitas data adalah kesalahan pembacaan yang disengaja. Pastikan dua hal ini dipisahkan di logika simulator dan jejak audit.

## 3. Kontrak pesan: jangan diubah tanpa mendokumentasikan migrasi

Setiap **perangkat** mengirim **satu pesan JSON** setiap *tick* (~1 detik). Dalam tick yang sama, keempat perangkat dari pompa yang sama memakai waktu kejadian yang sama dan kunci siklus `(run_id, machine_id, tick_id)` agar fase 2 bisa menggabungkan tekanan, debit, dan arus secara aman.

Contoh pesan motor:

```json
{
  "run_id": "ca1e528d-4bed-49bf-bfa7-ceb3f0937a81",
  "event_id": "ca1e528d-4bed-49bf-bfa7-ceb3f0937a81:PUMP-01-MOTOR:42",
  "tick_id": 42,
  "device_id": "PUMP-01-MOTOR",
  "device_type": "motor",
  "machine_id": "PUMP-01",
  "timestamp": "2026-11-23T08:00:42Z",
  "data": {
    "current_a": 42.0,
    "motor_temp_c": 55.0,
    "status": "RUN"
  }
}
```

Ketentuan identitas dan waktu kejadian:

- `run_id`: UUID baru setiap sesi simulator, termasuk saat memakai seed yang sama.

- `event_id`: identitas logis pembacaan; dibutuhkan untuk mendeteksi duplikat pada fase 2.
- `tick_id`: nomor siklus yang berurutan pada satu sesi simulator; untuk menghubungkan empat sensor per pompa.
- `device_type`: gunakan salah satu dari `pressure_suction`, `pressure_discharge`, `flowmeter`, `motor`.
- `timestamp`: waktu UTC format ISO 8601 dengan akhiran `Z`; referensi **waktu kejadian**, bukan waktu saat pesan masuk MongoDB.

Pada pesan tekanan hisap/buang dan flowmeter, `data` hanya berisi pengukuran milik perangkat tersebut. Setiap pesan **selalu** memiliki lima field wajib dari dosen, ditambah `run_id`, `event_id`, dan `tick_id`.

**Aturan desain untuk fase 2:** jangan kirim `fault_type`, `scenario`, `is_dry_run`, atau label kebenaran gangguan ke **payload telemetri produksi**. Detektor Spark nantinya harus menyimpulkan kondisi dari pembacaan sensor. Audit simulator menyimpan ground truth gangguan dan injeksi secara terpisah dari telemetri produksi. Bukti sensor yang belum memenuhi seluruh aturan deteksi tidak cukup untuk mengonfirmasi gangguan.

**Kontrak fase 1:**

| Objek | Nilai |
|---|---|
| MQTT topic | `pid/2b/telemetry/<machine_id>/<device_id>` |
| Kafka topic | `pump.telemetry.raw` |
| MongoDB database | `pid2b_raw` |
| MongoDB collection | `telemetry` |
| Jumlah pompa | 5 |
| Jumlah perangkat | 20 |
| Target live throughput | sekitar 20 pesan/detik total |

Nilai nama broker, listener, kredensial nonrahasia, dan port internal diputuskan dalam Compose lalu dicatat di README. Jangan membuat endpoint host `localhost` dipakai untuk komunikasi antarkontainer; gunakan nama service Compose.

## 4. Simulator: perilaku yang benar-benar harus dibuat

### 4.1 Mode utama

Buat simulator Python yang:

1. Memelihara kondisi internal **per pompa**; bukan membuat seluruh sensor independen memakai `random.uniform()` tanpa hubungan.
2. Menghasilkan pembacaan sensor normal dengan *noise* kecil dan wajar, dalam rentang normal pada sebagian besar waktu.
3. Mengirim **20 pesan setiap ~1 detik**, yaitu satu pesan tiap perangkat, melalui MQTT.
4. Mendukung konfigurasi `SIM_SEED` agar skenario bisa direproduksi serta `SIM_PROFILE=demo|normal`.
5. Berjalan terus sampai dihentikan secara wajar (SIGTERM/SIGINT) dan mencoba *reconnect* ketika MQTT belum siap/terputus.

### 4.2 Skenario demo otomatis

Mode `demo` menggunakan jadwal berbasis waktu simulasi (bukan tombol GUI). Desain minimal:

- `PUMP-01`: mayoritas normal (pembanding sehat).
- `PUMP-02`: mengalami episode **dry-run**.
- `PUMP-03`: mengalami episode **kavitasi**.
- `PUMP-04`: memiliki episode **DOWN tak terencana** agar fase 2 bisa menghitung availability.
- `PUMP-05`: normal atau penurunan performa ringan opsional.

Skenario perlu berulang/terjadwal dalam durasi demo yang praktis; jangan menunggu berjam-jam untuk melihat gangguan. Parameter durasi periode dan lama episode boleh berupa variabel lingkungan. Saat kembali normal, nilai sensor pulih ke kisaran sehat.

**Dry-run:** `status=RUN`, debit turun mendekati nol, arus motor turun tajam relatif terhadap nilai normal pompa yang sama. **Kavitasi:** tekanan hisap di bawah ambang yang dapat dikonfigurasi, disertai debit yang berfluktuasi tinggi antar-tick. **DOWN:** `status=DOWN`, debit hampir nol, arus turun ke level motor berhenti; simpan `downtime_type="unplanned"` pada pesan motor selama gangguan ini. `downtime_type` adalah pilihan skema proyek untuk mendukung availability pada fase 2, bukan field yang ditentukan dosen.

Tidak perlu model fisika CFD, machine learning, animasi air, endpoint kontrol skenario, atau dashboard pada fase 1.

### 4.3 Menghindari bug sinkronisasi

- Semua perangkat pada **pompa yang sama dan tick yang sama** menggunakan `timestamp`/`tick_id` bersama.
- Semua pembacaan dibuat dari **satu state pompa yang sama** pada tick tersebut.
- Setiap pembacaan dari setiap perangkat mempunyai satu event_id yang stabil pada retransmisi.
- Format `event_id` adalah `run_id:device_id:tick_id`. Setiap sesi baru memakai `run_id` baru meskipun nomor tick dimulai lagi dari nol.
- Pesan sensor tiap perangkat harus dapat dipetakan dengan pasti ke `machine_id` yang sama.

## 5. Injeksi 3 jenis data kotor (wajib dimulai sekarang)

Untuk fase 1 pilih tepat tiga kategori ini:

| Jenis | Contoh injeksi | Penjelasan |
|---|---|---|
| `missing` | `"current_a": null` | Nilai penting hilang tetapi struktur JSON tetap dapat dibaca. |
| `out_of_range` | `"flow_m3h": 99999` | Angka tidak masuk akal untuk rancangan sensor. |
| `inconsistent_format` | `"status": "running"` atau `"run"` | Variasi format untuk status `RUN`. |

Persentase harus dapat diubah lewat konfigurasi, misalnya `DIRTY_MISSING_PCT`, `DIRTY_OUT_OF_RANGE_PCT`, dan `DIRTY_FORMAT_PCT` (default 0% untuk demo bersih). Tentukan definisi persentase secara jelas sebagai peluang injeksi per pesan **yang eligible** untuk kategori tersebut; jangan menjanjikan persentase persis sama pada sampel singkat.

**Syarat penting:**

- Kirim pesan kotor **apa adanya** melalui MQTT → Kafka → MongoDB; jangan dibersihkan oleh bridge atau raw writer.
- Laporkan di log simulator setidaknya penghitung `generated`, `injected_missing`, `injected_out_of_range`, `injected_inconsistent_format`, dan hasil per kategori. Hitung berdasarkan injeksi yang sungguh dilakukan, bukan probabilitas konfigurasi.
- Simpan audit *ground truth* kategori injeksi di tempat terpisah dari payload telemetri (contoh JSONL log di kontainer atau stdout yang bisa dibaca lewat `docker compose logs simulator`). Audit harus memungkinkan pemeriksaan jumlah yang benar-benar disisipkan saat fase 2.
- Penyaringan/normalisasi lengkap, jumlah yang tertangkap, serta penanganan data quality adalah **pekerjaan fase 2** menggunakan Pandas/Airflow; fase 1 harus menyiapkan bukti untuk mengujinya.
- Gangguan fisik dan injeksi data kotor boleh terjadi pada siklus yang sama. Demo bersih menjalankan episode fisik dengan semua persentase nol. Uji kotor menjalankan jadwal fisik yang sama dengan probabilitas yang diatur. Setiap pesan motor eligible untuk missing pada arus, setiap flowmeter untuk out_of_range pada debit, dan motor RUN untuk inconsistent_format pada status. Undian tiap kategori independen.

## 6. Komponen ingestion dan storage

### MQTT

- Jalankan broker MQTT di Docker Compose (misalnya Mosquitto).
- Simulator *publish* JSON ke topik yang ditentukan.
- Bridge menjadi subscriber MQTT; tidak boleh membaca data simulator langsung lewat Python import.

### Bridge MQTT → Kafka

- Implementasikan proses yang subscribe ke topik `pid/2b/telemetry/#` lalu mengirim payload yang **tidak dimodifikasi** ke Kafka `pump.telemetry.raw`.
- Sertakan penanganan reconnect, logging error, dan startup retry.
- Pesan JSON tidak boleh diubah menjadi format yang kehilangan field aslinya.

### Kafka → MongoDB

- Buat konsumen Kafka terpisah yang menulis tiap pesan **mentah** ke `pid2b_raw.telemetry`.
- Simpan payload asli sebagai dokumen terstruktur atau sebagai objek `raw_payload`, beserta metadata ingestion yang terpisah (`ingested_at`, `kafka_partition`, `kafka_offset`) bila membantu.
- **Jangan deduplikasi pada raw storage**: data duplikat adalah salah satu objek audit/data-quality potensial. Untuk menghindari penulisan ulang karena restart consumer, tentukan kebijakan idempotensi berbasis kombinasi partisi+offset dan dokumentasikan; jangan memakai `event_id` sebagai kunci unik global raw data.
- Commit offset Kafka hanya setelah data tersimpan dengan sukses. Terapkan retry bila MongoDB belum siap.
- Tidak boleh ada jalur pintas `simulator → MongoDB`.

## 7. Docker dan struktur repositori

Gunakan `docker-compose.yml` di root. Minimal service fase 1:

```text
mqtt
kafka
mongodb
simulator
mqtt-kafka-bridge
kafka-mongo-writer
```

Gunakan image publik yang versinya dipin (hindari tag `latest`), satu broker Kafka lokal yang praktis, dan jaringan internal Compose. Tambahkan healthcheck atau retry yang relevan agar tidak gagal hanya karena urutan startup. Hindari dependensi cloud atau instalasi Kafka/MongoDB manual di komputer host.

Root proyek Compose adalah direktori `Tugas Akhir/`. Implementasinya tersusun sebagai berikut.

```text
Tugas Akhir/
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── .env.example
├── README.md
├── PHASE_1_TOPIK_2B.md
├── HANDOFF_PHASE_1.md
├── src/       # model.py, simulator.py, transport.py, bridge.py, writer.py
├── tests/     # test_phase1.py
└── scripts/   # verify.sh, verify_phase1.py
```

Jangan commit password, volume database, file `.env` nyata, virtual environment, atau hasil dump besar. Jika Docker butuh file init, sertakan skrip yang membuat kondisi dari nol.

`README.md` fase 1 minimal menjelaskan prasyarat Docker, cara menjalankan `docker compose up --build`, cara melihat log, menjalankan verifikasi, cara menghentikan service, dan catatan komponen yang **belum** dibuat untuk fase 2/3.

## 8. Acceptance test — syarat kelulusan fase 1

**Codex harus menambahkan tes/verifier dan benar-benar menjalankannya bila Docker tersedia.** Jangan menyatakan PASS hanya karena file ada.

- [x] `docker compose config` valid.
- [x] `docker compose up --build -d` menjalankan semua service fase 1 tanpa crash loop.
- [x] Tepat **5 machine ID** (`PUMP-01` … `PUMP-05`) dan **20 device ID** unik ditemukan di stream/MongoDB.
- [x] Dalam periode sampling yang cukup (misalnya 30 detik), throughput mendekati **20 pesan/detik** total; catat hitungan aktual dan toleransi jika ada startup delay.
- [x] Pesan punya `device_id`, `device_type`, `machine_id`, `timestamp`, `data`, serta `run_id`, `event_id`, dan `tick_id`. Sesi baru menghasilkan identitas baru dan retransmisi mempertahankan identitas pembacaan.
- [x] Untuk satu `(run_id, machine_id, tick_id)`, empat perangkat berbagi satu timestamp.
- [x] Verifier membuktikan pesan melewati **MQTT → Kafka → MongoDB**, bukan hanya tersimpan karena insert langsung.
- [x] Payload asli berhasil disimpan di MongoDB tanpa pembersihan oleh bridge/writer.
- [x] Mode `demo` menghasilkan pola dry-run pada PUMP-02 dan kavitasi pada PUMP-03; ini diverifikasi dari **nilai sensor** tanpa membaca label skenario sebagai jawaban.
- [x] Episode `DOWN` tak terencana pada PUMP-04 terlihat dari telemetri motor.
- [x] Uji kotor membandingkan ketiga kategori di audit dan MongoDB, termasuk injeksi saat gangguan fisik. Demo bersih memperlihatkan episode dengan bukti sensor utuh.
- [x] Restart salah satu consumer tidak membuat layanan diam-diam berhenti; kebijakan duplikasi/replay tercatat.
- [x] README dan `.env.example` cukup untuk menjalankan ulang dari repositori, tanpa konfigurasi rahasia.

**Bukti minimum yang dilaporkan Codex:** output `docker compose ps`, ringkasan verifier, hitungan pesan di Kafka/MongoDB, contoh payload valid dan data kotor, serta log skenario. Jangan memalsukan output. Jika Docker tidak tersedia, tulis `NOT TESTED` untuk pengujian runtime dan jelaskan blocker.

## 9. Instruksi kerja untuk Codex

1. Baca dokumen ini dan berkas tugas dosen yang tersedia di repo. Ini **repo baru dari nol**; jangan mengimpor rancangan besar atau file dari proyek lama kecuali pengguna secara eksplisit meminta.
2. Implementasikan hanya fase 1. Jangan menambahkan Spark, MySQL, Airflow, warehouse, Grafana/Flask, ML, sistem notifikasi, atau UI kontrol skenario sekarang.
3. Jaga kontrak topik dan pesan pada §3 agar fase 2 bisa membaca stream yang sama. Jika ada masalah teknis nyata, catat alasan serta perubahan secara eksplisit sebelum lanjut.
4. Buat unit test untuk format pesan, konsistensi sensor dan tick, skenario gangguan, serta injeksi data kotor. Buat integration verifier untuk MQTT/Kafka/MongoDB.
5. Jalankan test yang memungkinkan di lingkungan saat ini. Perbaiki kegagalan yang ditemukan, lalu beri hasil **PASS / FAIL / NOT TESTED** per acceptance test.
6. Perbarui `README.md` dengan cara menjalankan dan cara memverifikasi dari kondisi bersih.
7. Buat `HANDOFF_PHASE_1.md`: daftar file dan service, kontrak final (topic, collection, payload), perintah tes yang benar-benar dijalankan beserta hasil, masalah yang masih ada, serta rekomendasi integrasi fase 2.
8. Jangan menyatakan proyek final selesai. Jangan menambahkan fitur hanya karena terlihat menarik.

## 10. Definition of done

Fase 1 dianggap selesai **hanya bila** simulator 20 perangkat dapat berjalan di Docker, menghasilkan perubahan sensor yang masuk akal, mengirim data melalui MQTT → Kafka, dan MongoDB menerima raw telemetri serta contoh tiga jenis data kotor; ada bukti tes yang bisa diulang.

**Bukan bagian fase 1:** deteksi alert Spark secara operasional, availability harian, tujuh hari backfill warehouse, proses data quality final, dashboard, laporan analisis akhir. Seluruhnya wajib tetap direncanakan untuk fase 2 dan fase 3 agar proyek final memenuhi instruksi dosen.
