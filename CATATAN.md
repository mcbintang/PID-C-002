# Laporan Progres Fase 1 — Topik 2B: Stasiun Pompa Air

**Mata kuliah:** Pengolahan dan Integrasi Data (PID)  
**Topik:** 2B — Industrial Predictive Maintenance: Stasiun Pompa Air  
**Fase:** 1 — Simulator, ingestion, dan raw storage  
**Tanggal verifikasi:** 23 November 2026  
**Lingkungan uji kedua:** Windows PowerShell + Docker Desktop (laptop kedua)  
**Status:** **PASS untuk verifikasi *live ingestion* di laptop kedua; pengujian *dirty-data* dan *retransmission* belum diulang pada laptop kedua.**

> **Batas klaim:** Catatan ini mendokumentasikan hasil nyata yang terlihat pada terminal laptop kedua. Hasil dari `HANDOFF_PHASE_1.md` adalah catatan pengujian sebelumnya, bukan bukti bahwa setiap pengujian tersebut sudah diulang pada laptop kedua. Fase 1 bukan keseluruhan proyek akhir dan belum memenuhi checkpoint W3 karena Spark Structured Streaming belum dibangun.

## 1. Tujuan Fase 1

Membuat simulator Python yang mengeluarkan data sensor virtual dari **5 pompa dan 20 perangkat**, meneruskan data melalui **MQTT → bridge → Kafka**, lalu menyimpan pesan mentah di **MongoDB**. Semua service dijalankan melalui Docker Compose.

Fase ini merupakan dasar untuk pekerjaan selanjutnya: Spark Streaming, analisis dry-run/kavitasi, ETL historis, warehouse, dan dashboard. Persyaratan lengkap proyek tetap mengikuti `README.md`, `TOPIK-2.md`, dan `RUBRIK.md` dosen.

### Komponen yang sudah diimplementasikan

| Komponen | Peran | Bukti saat ini |
|---|---|---|
| `simulator` | Menghasilkan telemetri 5 pompa / 20 perangkat dan skenario gangguan | Container running; log naik 20 pesan per tick |
| `mqtt` | Broker pesan IoT | Container running |
| `mqtt-kafka-bridge` | Meneruskan payload MQTT ke Kafka | Container healthy; rekonsiliasi sampel berhasil |
| `kafka` | Menyediakan aliran pesan | Container running; rekonsiliasi sampel berhasil |
| `kafka-mongo-writer` | Menulis record Kafka ke MongoDB | Container running; rekonsiliasi sampel berhasil |
| `mongodb` | Penyimpanan pesan mentah | Container running; dokumen tersimpan |

Model simulasi memiliki skenario **normal, dry-run (PUMP-02), kavitasi (PUMP-03), dan downtime tak terencana (PUMP-04)**. PUMP-01 dan PUMP-05 tetap normal dalam profil demo. Profil demo mengulangi episode pada tick 6–13 dari siklus 20 tick.

Tiga injeksi data kotor tersedia dalam kode: `missing`, `out_of_range`, dan `inconsistent_format`. **Pada pengujian live ini, konfigurasi default menetapkan persentase injeksi ke 0%, sehingga tidak ada injeksi kotor pada log yang diperiksa.**

## 2. Langkah reproduksi untuk anggota kelompok

> Jalankan perintah dari direktori yang berisi `docker-compose.yml`, bukan direktori induk ZIP. Docker Desktop harus sudah berjalan. Pengunduhan image/build pertama memerlukan koneksi internet.

### A. Jalankan dan cek container (PowerShell)

```powershell
# Di direktori Tugas Akhir/
docker compose up --build -d
docker compose ps
```

Konfigurasi bawaan di `docker-compose.yml` sudah memiliki nilai default, jadi `.env` **tidak wajib** untuk demo bersih. Jangan menambahkan `down -v` jika ingin mempertahankan data hasil uji.

### B. Pantau generator dan writer

```powershell
docker compose logs --tail=20 simulator
docker compose logs --tail=20 mqtt-kafka-bridge kafka-mongo-writer
```

### C. Periksa data MongoDB

```powershell
docker compose exec -T mongodb mongosh --quiet pid2b_raw --eval 'db.telemetry.countDocuments({})'

docker compose exec -T mongodb mongosh --quiet pid2b_raw --eval 'db.telemetry.findOne()'
```

### D. Jalankan verifikasi live end-to-end

```powershell
docker compose exec -T simulator python -m scripts.verify_phase1 live
```

**Catatan:** verifier mengamati pesan MQTT selama sekitar **30 detik** sebelum mencetak `PASS` pertama; tidak ada output segera bukan berarti macet. Verifier kemudian membandingkan sampel MQTT dengan Kafka dan MongoDB.

### E. Pengujian lanjutan yang belum diulang di laptop kedua

Proyek menyediakan `scripts/verify.sh` untuk uji live, injeksi kotor, restart writer, dan retransmisi. Jalankan dari shell POSIX (misalnya Git Bash/WSL dengan Docker terintegrasi), bukan PowerShell murni:

```sh
sh scripts/verify.sh
```

Script tersebut **menambahkan data pengujian ke raw storage** dan me-restart writer selama tes. Simpan log/audit yang diperlukan sebelum menghapus atau membuat ulang container. Jangan mengklaim tes lanjutan di laptop kedua telah lulus sebelum hasilnya terlihat.

## 3. Bukti hasil uji laptop kedua

### A. Container berhasil berjalan

Perintah:

```powershell
docker compose ps
```

**Hasil:** keenam service berstatus `Up`; service bridge berstatus `healthy`.

- `kafka`: Up
- `kafka-mongo-writer`: Up
- `mongodb`: Up
- `mqtt`: Up
- `mqtt-kafka-bridge`: Up (healthy)
- `simulator`: Up

Ini membuktikan startup container, tetapi **sendirian belum membuktikan** data melewati seluruh pipeline.

### B. Simulator menghasilkan 20 pembacaan per tick

Dari log `simulator`:

```text
tick_id=24 -> generated=500
tick_id=25 -> generated=520
tick_id=26 -> generated=540
```

Terlihat penambahan **20 pembacaan per tick**. Log juga menunjukkan PUMP-02 `dry_run`, PUMP-03 `cavitation`, dan PUMP-04 `down` pada tick 26, sedangkan pada tick 14–25 semuanya `normal`.

### C. MongoDB menerima data

Perintah:

```powershell
docker compose exec -T mongodb mongosh --quiet pid2b_raw --eval 'db.telemetry.countDocuments({})'
```

**Output aktual saat diperiksa:**

```text
1900
```

Angka **1.900** adalah jumlah total dokumen pada saat query tersebut dijalankan, **bukan ukuran sampel verifier 30 detik**.

### D. Verifier live: PASS

Perintah:

```powershell
docker compose exec -T simulator python -m scripts.verify_phase1 live
```

**Output aktual yang diperoleh:**

```text
PASS 20.00 messages/s over 30 s
PASS 5 pumps, 20 devices, 28 full ticks; dry-run tick=106, cavitation window ends=109, DOWN tick=106
clean sample {"run_id": "29cfa6e4-6efb-45a5-bdf4-8b1b3ea40ebd", "event_id": "29cfa6e4-6efb-45a5-bdf4-8b1b3ea40ebd:PUMP-01-PS:102", "tick_id": 102, "machine_id": "PUMP-01", "device_id": "PUMP-01-PS", "device_type": "pressure_suction", "timestamp": "2026-11-23T03:01:11.926Z", "data": {"suction_bar": 1.4}}
PASS MQTT=600 Kafka=600 MongoDB=600
```

**Interpretasi:** selama pengamatan 30 detik, verifier menerima **600 pesan MQTT**, menemukan **600 record Kafka** terkait, dan mencocokkannya dengan **600 dokumen MongoDB**. Verifier juga berhasil memeriksa inventaris 5 pompa/20 perangkat dan menemukan pola dry-run, kavitasi, serta DOWN pada data sensor. Ini adalah bukti jalur live **MQTT → Kafka → MongoDB** berfungsi pada laptop kedua.

**Penting:** skenario di log adalah *ground truth* simulator. Baris PASS untuk pola fisik bukan berarti alert produksi Spark sudah dibuat; Spark baru dikerjakan di fase berikutnya.

## 4. Status terhadap target proyek

| Target | Status per 23 Nov 2026 | Catatan |
|---|---|---|
| Simulator 5 pompa / 20 perangkat | **PASS (live)** | 20 pesan/detik dan inventaris diverifikasi |
| MQTT → Kafka → MongoDB | **PASS (live)** | 600 = 600 = 600 pada sampel verifier |
| Docker Compose di laptop kedua | **PASS (startup)** | 6 service berjalan |
| Skenario dry-run, kavitasi, DOWN | **PASS (pola simulasi)** | Belum merupakan alert Spark |
| Injeksi 3 jenis data kotor | **Tersedia dalam kode; belum diuji ulang di laptop kedua** | Default live: 0% |
| Restart writer / retransmisi | **Belum diuji ulang di laptop kedua** | Ada script pengujian |
| Spark Structured Streaming 1 & 10 menit | **Belum dikerjakan (Fase 2)** | Wajib untuk checkpoint W3 |
| MySQL, Airflow, Pandas, warehouse, backfill 7 hari | **Belum dikerjakan (Fase 2)** | Wajib untuk proyek final |
| Dashboard real-time + historis | **Belum dikerjakan (Fase 3)** | Wajib untuk proyek final |

## 5. Tindak lanjut untuk kelompok

1. **Review Fase 1:** cek kode, hasil live verifier, dan ulangi `sh scripts/verify.sh` jika tersedia Git Bash/WSL.
2. **Simpan artefak pengujian:** tangkapan layar `docker compose ps`, output verifier, dan commit/tautan repository.
3. **Fase 2:** mulai dari Spark Structured Streaming agar agregasi window 1/10 menit, total debit stasiun, dan alert signature bisa didemokan; lanjutkan master data, ETL, warehouse, data quality, dan backfill.
4. **Fase 3:** dashboard, integrasi final, laporan, slide, dan video demo.

**Kesimpulan yang aman untuk dilaporkan:** *Fase 1 telah berhasil diuji pada laptop kedua untuk startup Docker Compose serta live ingestion 20 pesan/detik dengan pencocokan 600 pesan MQTT, 600 record Kafka, dan 600 dokumen MongoDB. Uji dirty-data/retransmission pada laptop kedua dan bagian proyek final lainnya masih dilanjutkan.*

---

**Referensi internal proyek:** `README.md` (core stack dan milestone), `TOPIK-2.md` (varian B), `RUBRIK.md` (penilaian), `PHASE_1_TOPIK_2B.md` (kontrak fase), `HANDOFF_PHASE_1.md` (catatan pengujian lokal sebelumnya), `scripts/verify_phase1.py` dan `scripts/verify.sh` (verifier).
