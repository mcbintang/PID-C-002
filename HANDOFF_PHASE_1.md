# Handoff fase 1 — Stasiun Pompa Air

## Komponen yang diserahkan

| Berkas | Tanggung jawab |
|---|---|
| `docker-compose.yml`, `Dockerfile`, `requirements.txt`, `.dockerignore` | Broker MQTT, broker Kafka, MongoDB, simulator, bridge dan writer pada jaringan Compose lokal |
| `src/model.py`, `src/simulator.py` | Keadaan lima pompa, 20 perangkat, jadwal gangguan, injeksi, audit per tick, publikasi MQTT QoS 1 |
| `src/bridge.py`, `src/transport.py` | Subscriber MQTT persisten, pengiriman byte asli ke Kafka, PUBACK sesudah konfirmasi Kafka |
| `src/writer.py` | Consumer group `pid2b-raw-v1`, upsert per offset, commit setelah MongoDB mengakui write |
| `tests/test_phase1.py`, `scripts/verify.sh`, `scripts/verify_phase1.py` | Unit test, pengamatan lintas broker, rekonsiliasi audit, uji restart dan retransmisi |
| `README.md`, `.env.example`, `PHASE_1_TOPIK_2B.md`, `CONTEXT.md` | Cara menjalankan, konfigurasi demo, kontrak pesan, istilah domain |

## Kontrak untuk konsumen berikutnya

- MQTT memakai `pid/2b/telemetry/<machine_id>/<device_id>`. Kafka memakai `pump.telemetry.raw` dengan key `machine_id`. MongoDB menyimpan objek `raw_payload` di koleksi `pid2b_raw.telemetry`, beserta waktu masuk, topik, partisi dan offset.
- Field wajib adalah `run_id`, `event_id`, `tick_id`, `machine_id`, `device_id`, `device_type`, `timestamp` UTC dan `data`. Gabungkan pembacaan pada `(run_id, machine_id, tick_id)`. Setiap perangkat mempertahankan `run_id:device_id:tick_id` saat mengirim ulang.
- Empat perangkat per pompa adalah tekanan hisap (`suction_bar`), tekanan buang (`discharge_bar`), flowmeter (`flow_m3h`) dan motor (`current_a`, `motor_temp_c`, `status`, serta `downtime_type` selama DOWN).
- Audit stdout memetakan skenario ke pompa dan injeksi ke event_id. Simpan audit sebelum membuat ulang kontainer. Deteksi di fase 2 memerlukan seluruh bukti dalam aturan terkait. Misalnya, debit yang rendah saat arus hilang belum cukup untuk mengonfirmasi dry-run.

## Hasil pengujian

Pengujian dilakukan pada Docker lokal, 23 November 2026. Dari direktori ini, `python3 -m unittest discover -s tests -v` meluluskan enam unit test. `python3 -m compileall -q src scripts tests`, `sh -n scripts/verify.sh`, dan `docker compose config --quiet` masing-masing keluar dengan kode 0.

Uji final menjalankan `COMPOSE_PROJECT_NAME=pid2b-phase1-uji-final sh scripts/verify.sh` memakai jaringan dan tiga volume baru. Verifier keluar dengan kode 0. Semua kriteria §8 **PASS** pada lingkungan lokal ini.

```text
PASS 20.00 messages/s over 30 s
PASS 5 pumps, 20 devices, 28 full ticks; dry-run tick=11, cavitation window ends=29, DOWN tick=11
clean sample {"run_id": "c80d518d-da72-4538-b1f9-66fb4c5e138e", "event_id": "c80d518d-da72-4538-b1f9-66fb4c5e138e:PUMP-01-PS:10", "tick_id": 10, "machine_id": "PUMP-01", "device_id": "PUMP-01-PS", "device_type": "pressure_suction", "timestamp": "2026-11-23T01:43:56.189Z", "data": {"suction_bar": 1.33}}
PASS MQTT=600 Kafka=600 MongoDB=600
PASS dirty MongoDB=320, audit={'out_of_range': 80, 'missing': 80, 'inconsistent_format': 72}, scenarios={'PUMP-01': 'normal', 'PUMP-02': 'dry_run', 'PUMP-03': 'cavitation', 'PUMP-04': 'down', 'PUMP-05': 'normal'}
dirty sample {"run_id": "ecbc8680-ed99-4a93-9be1-549f973e5feb", "event_id": "ecbc8680-ed99-4a93-9be1-549f973e5feb:PUMP-02-MOTOR:6", "tick_id": 6, "machine_id": "PUMP-02", "device_id": "PUMP-02-MOTOR", "device_type": "motor", "timestamp": "2026-11-23T01:44:34.991Z", "data": {"motor_temp_c": 52.35, "status": "running", "current_a": null}}
PASS MQTT=3 Kafka=3 MongoDB=3
PASS writer after restart, same event_id at three offsets
```

Keluaran `docker compose -p pid2b-phase1-uji-final ps --format "table {{.Service}}\t{{.Status}}"` saat pengujian berlangsung:

```text
SERVICE              STATUS
kafka                Up 38 seconds
kafka-mongo-writer   Up 37 seconds
mongodb              Up 38 seconds
mqtt                 Up 39 seconds
mqtt-kafka-bridge    Up 37 seconds (healthy)
simulator            Up 34 seconds
```

Satu baris audit dari log simulator selama demo bersih:

```json
{"run_id": "c80d518d-da72-4538-b1f9-66fb4c5e138e", "tick_id": 6, "scenarios": {"PUMP-01": "normal", "PUMP-02": "dry_run", "PUMP-03": "cavitation", "PUMP-04": "down", "PUMP-05": "normal"}, "injections": {}, "counts": {"generated": 140, "injected_missing": 0, "injected_out_of_range": 0, "injected_inconsistent_format": 0}}
```

Saat pengujian awal, menunggu Kafka sebelum berlangganan MQTT pernah membuat startup Compose kehabisan waktu. Verifier juga pernah meminta offset saat broker masih memilih leader. Pada versi yang lulus, bridge berlangganan MQTT lebih dahulu, menunggu konfirmasi Kafka sebelum PUBACK, dan verifier mencoba ulang pembacaan metadata serta offset selama startup.

## Cakupan acceptance

| Kriteria §8 | Bukti yang diperiksa |
|---|---|
| Konfigurasi dan startup | `docker compose config --quiet`, `up --build -d`, dan `ps` |
| Inventaris dan throughput | Perangkat, pompa dan laju MQTT selama 30 detik, dengan pencocokan seluruh sampel sampai raw storage |
| Skema dan siklus | Dua sesi dengan seed sama dalam unit test, serta ID dan timestamp empat perangkat pada setiap siklus penuh dalam sampel |
| Jalur ingestion dan keutuhan payload | Byte MQTT pada offset Kafka, kemudian objek JSON pada dokumen MongoDB untuk offset itu |
| Dry-run | Arus di bawah separuh median sehat PUMP-02, debit di bawah 1 m³/jam dan motor RUN |
| Kavitasi | Empat tick berturut-turut pada PUMP-03 dengan tekanan hisap rendah dan simpangan baku debit di atas 30 m³/jam |
| DOWN | PUMP-04 melaporkan DOWN tak terencana, arus dan debit mendekati nol |
| Data kotor | Jenis injeksi per event_id dan total per kategori cocok dengan 320 pembacaan. Delapan tick DOWN menjelaskan mengapa 72 dari 80 pesan motor memenuhi syarat injeksi format status RUN. |
| Restart writer dan retransmisi | Satu pembacaan asli dan dua salinannya memiliki event_id yang sama serta tiga offset dan tiga dokumen raw berbeda |
| Reproduksi | Konfigurasi bawaan, petunjuk README dan pengujian pada proyek Compose dengan volume baru |

Angka ambang pada tabel adalah kriteria uji pola simulator. Pengujian dilakukan pada Docker lokal di lingkungan ini. Komputer dosen belum diuji. Prioritas pertama fase 2 untuk W3 adalah agregasi arus per pompa pada window waktu kejadian 1 dan 10 menit di Spark Structured Streaming.
