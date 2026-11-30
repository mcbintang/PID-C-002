# Topik 3 — Smart Greenhouse / Precision Agriculture

Pengelola pertanian ingin menjaga kondisi tanaman optimal dengan memantau lingkungan secara real-time dan memberikan rekomendasi kendali aktuator (pompa, katup) berbasis data.

## Varian A — Greenhouse Hidroponik

Greenhouse hidroponik dengan beberapa bed tanaman dan tangki nutrisi.

| Perangkat | Jumlah min. | Field | Rentang normal |
|---|---|---|---|
| Sensor larutan nutrisi | 8 | `ph`, `ec_ms_cm`, `water_temp_c` | pH 5.5–6.5, EC 1.2–2.4 mS/cm, 18–26 °C |
| Sensor iklim | 8 | `air_temp_c`, `humidity_pct`, `light_lux` | 18–30 °C, 50–80 % |
| Pompa dosing/sirkulasi | 4 | `pump_on`, `dose_ml` | — |

**Tantangan signature — Rekomendasi dosing nutrisi dan pompa berbasis aturan**
- Aturan pH: bila rata-rata 10 menit pH > 6.5 → rekomendasi dosis *pH down*; < 5.5 → *pH up*.
- Aturan EC: EC < batas bawah → rekomendasi tambah nutrisi; EC > batas atas → tambah air.
- Ambang per jenis tanaman disimpan di MySQL. Rekomendasi dicatat sebagai *event* dan ditampilkan di dashboard, termasuk *cooldown* agar tidak berulang setiap detik.

## Varian B — Irigasi Lahan Terbuka

Lahan pertanian terbuka dengan sensor kelembaban tanah multi-kedalaman, stasiun cuaca, dan katup irigasi per blok.

| Perangkat | Jumlah min. | Field | Rentang normal |
|---|---|---|---|
| Sensor tanah (10/30/60 cm) | 12 | `moisture_pct`, `soil_temp_c` | 15–45 % VWC |
| Stasiun cuaca | 2 | `air_temp_c`, `humidity_pct`, `wind_ms`, `rain_mm`, `solar_wm2` | — |
| Katup irigasi | 6 | `valve_open`, `flow_lpm` | — |

**Tantangan signature — Penjadwalan irigasi dengan neraca air sederhana**
- Estimasi evapotranspirasi harian sederhana (mis. rumus Hargreaves dari suhu min/maks dan radiasi).
- Neraca air per blok: `defisit = defisit_kemarin + ET − hujan − irigasi`.
- Rekomendasi irigasi (blok dan volume) bila defisit melewati ambang; tunda bila hujan terdeteksi.

## Contoh Skema Pesan

```json
{
  "device_id": "BED-02-NUT",
  "device_type": "nutrient",
  "zone_id": "BED-02",
  "timestamp": "2026-11-20T09:15:02Z",
  "data": { "ph": 6.1, "ec_ms_cm": 1.8, "water_temp_c": 22.4 }
}
```

Field `device_id`, `device_type`, `zone_id`, `timestamp`, dan `data` wajib ada.

## Data Kotor yang Disarankan

- Nilai di luar rentang fisik, mis. pH 15 atau kelembaban tanah 120 %.
- `null` akibat baterai sensor lemah.
- Format waktu tidak konsisten (epoch vs ISO 8601) atau zona waktu campur (WIB vs UTC).
- Pesan duplikat dari gateway LoRa.

## KPI Streaming dan Alert

- Window 5 dan 30 menit: rata-rata parameter per zona.
- Alert real-time: parameter keluar dari rentang tanaman.
- Varian A: lama waktu (menit) pH/EC di luar rentang per bed. Varian B: total air irigasi per blok.

## Saran Star Schema

- **Fakta**: `fact_zone_hourly`, `fact_recommendation` (atau `fact_irrigation`), `fact_alert`.
- **Dimensi**: `dim_zone`, `dim_crop` (ambang optimal dari MySQL), `dim_device`, `dim_time`.

## Kriteria Penerimaan

1. Minimal 20 perangkat dengan pola harian realistis (cahaya/suhu siang-malam, kelembaban turun bertahap lalu naik setelah irigasi/hujan).
2. Rekomendasi signature muncul sesuai aturan, dapat ditelusuri ke data pemicunya, dan tidak berulang tanpa *cooldown*.
3. Warehouse dapat menjawab: zona mana paling sering di luar kondisi optimal dan total rekomendasi/air per zona per hari.
4. Laporan data quality menjelaskan penanganan format waktu dan nilai mustahil, beserta jumlahnya.
