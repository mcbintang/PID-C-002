# Topik 1 — Smart Building Energy

Pengelola gedung ingin memantau konsumsi energi dan kondisi ruangan secara real-time, mendeteksi pemborosan atau gangguan, serta menganalisis tren historis untuk efisiensi.

## Varian A — Gedung Perkantoran

Gedung 10 lantai dengan meteran listrik, HVAC, dan sensor okupansi per lantai.

| Perangkat | Jumlah min. | Field | Rentang normal |
|---|---|---|---|
| Smart meter | 10 | `power_kw`, `energy_kwh`, `voltage_v` | 5–80 kW, 210–230 V |
| HVAC unit | 10 | `setpoint_c`, `supply_temp_c`, `status` | 16–28 °C |
| Sensor okupansi | 10 | `people_count`, `co2_ppm` | 0–150 orang, 400–1500 ppm |

Pola: beban tinggi pada jam kerja (08.00–17.00) hari kerja, rendah malam dan akhir pekan.

**Tantangan signature — Deteksi anomali energi dan beban puncak**
- Hitung *baseline* konsumsi per lantai untuk setiap **jam dalam hari dan jenis hari** (kerja/libur) dari data historis.
- Tandai anomali bila z-score konsumsi terhadap baseline **|z| > 3**, misalnya HVAC menyala penuh di lantai kosong pada malam hari.
- Alert beban puncak bila total gedung melewati ambang kontrak daya (disimpan di MySQL) dalam window 15 menit.

## Varian B — Rumah Sakit

Rumah sakit dengan ruang kritis, lemari pendingin obat/vaksin, dan UPS.

| Perangkat | Jumlah min. | Field | Rentang normal |
|---|---|---|---|
| Sensor ruang kritis (ICU/OK) | 8 | `temp_c`, `humidity_pct`, `pressure_pa` | 20–24 °C, 40–60 %, tekanan positif |
| Lemari pendingin obat | 8 | `temp_c`, `door_open` | 2–8 °C |
| UPS / panel listrik | 4 | `load_pct`, `battery_pct`, `on_battery` | beban < 80 % |

**Tantangan signature — Kepatuhan rantai dingin (*cold-chain compliance*)**
- Deteksi *excursion*: suhu lemari keluar dari 2–8 °C.
- Hitung **durasi** setiap excursion dan berikan alert bertingkat: *warning* > 5 menit, *critical* > 30 menit.
- Laporan harian per lemari: persentase waktu patuh dan jumlah excursion.

## Contoh Skema Pesan

```json
{
  "device_id": "MTR-F03",
  "device_type": "smart_meter",
  "location_id": "FLOOR-03",
  "timestamp": "2026-11-20T09:15:02Z",
  "data": { "power_kw": 42.7, "energy_kwh": 18234.5, "voltage_v": 221.4 }
}
```

Skema boleh diperluas, tetapi field `device_id`, `device_type`, `location_id`, `timestamp`, dan `data` wajib ada.

## Data Kotor yang Disarankan

- `power_kw`/`temp_c` bernilai `null`.
- Nilai mustahil, mis. `voltage_v` = 0 atau 999, suhu lemari −40 °C.
- Pesan duplikat dari meteran yang mengirim ulang.
- `energy_kwh` (kumulatif) yang turun, menandakan reset atau kesalahan.

## KPI Streaming dan Alert

- Window 1 dan 15 menit: rata-rata daya atau suhu per lokasi.
- Alert real-time sesuai tantangan signature.
- Varian A: rasio kWh per orang per lantai. Varian B: jumlah perangkat dalam kondisi alert.

## Saran Star Schema

- **Fakta**: `fact_reading_hourly` (agregat per perangkat per jam), `fact_alert`.
- **Dimensi**: `dim_device`, `dim_location` (lantai/ruang), `dim_time` (jam, hari, jenis hari), `dim_alert_type`.

## Kriteria Penerimaan

1. Minimal 20 perangkat mengirim data dengan pola harian yang realistis (beda jam kerja/malam atau beda jenis ruang).
2. Alert tantangan signature muncul di dashboard maksimal 1 menit setelah kondisi terjadi.
3. Warehouse dapat menjawab: lokasi mana yang paling boros/paling sering melanggar selama 7 hari, dan pada jam berapa.
4. Laporan data quality menunjukkan jumlah data kotor yang disisipkan dan yang tertangkap untuk tiap jenis.
