# Refleksi Individu — 255150307111051 Yanuar Risky Pratama

- **Kelompok:** PID-C-002 (Topik 2B: Stasiun Pompa Air)
- **GitHub:** [@HiHug0](https://github.com/HiHug0)
- **Peran:** Ingestion & Streaming
- **Komponen yang dimiliki:** Simulator, MQTT-Kafka Bridge, Kafka-Mongo Writer, Spark Structured Streaming; ditambah optimasi memori, debugging lintas komponen, desain UI dashboard, README.md, dan laporan
- **Bukti Commit Git:** seluruh commit saya dapat dilihat di https://github.com/mcbintang/PID-C-002/commits?author=HiHug0. Commit utama: `65c6e1f` (finalisasi integrasi pipeline dan data quality), `03598fe` (publikasi pipeline terverifikasi dan pengujian regresi), `e5a23da` (dokumentasi startup dan demo), `c962e95` (optimasi memori), `0da9e95` (README), `17ea56a` (laporan), `318a571` (slide), Dashboard Flask Dan Docker Compose

## 1. Kontribusi Utama
Peran utama saya adalah jalur ingestion dan streaming. Simulator Python menghasilkan telemetri 20 perangkat dari lima pompa dengan laju sekitar satu pesan per detik per perangkat, lalu menerbitkannya ke MQTT. Bridge meneruskan pesan ke topik Kafka `pump.telemetry.raw`. Dari Kafka, writer menyimpan pesan mentah ke MongoDB, sedangkan Spark Structured Streaming memvalidasi pembacaan, menghitung agregasi window 1 dan 10 menit, dan mendeteksi dry-run, kavitasi, serta alert ambang kritis. Simulator juga menjalankan siklus demo 20 detik, sehingga semua gangguan muncul otomatis tanpa injeksi manual, dan mencatat setiap data kotor yang disisipkan agar dapat dicocokkan oleh ETL.

Di luar peran tersebut, saya lebih banyak menangani tahap integrasi akhir. Saya menyatukan seluruh layanan dalam Docker Compose, menelusuri masalah yang melibatkan lebih dari satu komponen, merancang tampilan dashboard, serta menyusun README dan laporan. Kontribusi yang paling terukur adalah optimasi memori: total pemakaian seluruh kontainer turun dari sekitar 5 GB menjadi sekitar 3,2 GB, sehingga sistem dapat berjalan di laptop dengan alokasi Docker 4 GB tanpa mengurangi skala data (20 perangkat, 1 pesan/detik, riwayat tujuh hari).

Saya juga memverifikasi bahwa pipeline benar-benar menangani data kotor. Pada sesi live tanggal 6 Desember 2026, seluruh 299 data kotor yang disisipkan (126 missing, 52 out-of-range, 121 format tidak konsisten) tertangkap oleh ETL.

Sebagian besar kode dan dokumentasi yang saya kerjakan disusun dengan bantuan AI generatif, sesuai pernyataan pada laporan. Peran saya adalah menentukan kebutuhan dari ketentuan dosen, mengarahkan AI, menjalankan dan menguji hasilnya di laptop, serta memastikan angka yang ditulis berasal dari hasil eksekusi sistem.

## 2. Kendala yang Dihadapi & Solusi
- **Sistem tidak bisa berjalan di laptop dengan Docker 4 GB.** Dengan `docker stats`, saya menemukan Spark memakai ±1,9 GB, Airflow ±1,5 GB, dan Kafka ±780 MB karena semuanya memakai pengaturan memori bawaan. Solusinya: membatasi heap Spark (768 MB) dan Kafka (256 MB), cache MongoDB (256 MB), dan buffer pool MySQL (64 MB), mengurangi worker webserver Airflow menjadi satu, serta memberi `mem_limit` per layanan. Konsekuensinya, Airflow menjadi sedikit lebih lambat saat dibuka. Kompromi ini saya pilih dengan sadar dan saya dokumentasikan di README.
- **Build gagal karena timeout ke Docker Hub.** Saya mempelajari bahwa opsi `--build` selalu memeriksa image dasar ke Docker Hub meskipun image sudah ada di laptop. Solusinya: `--build` hanya dipakai pada startup pertama, dan selanjutnya cukup `docker compose up -d` yang tidak membutuhkan internet.
- **Airflow tidak bisa dibuka di `localhost:8080` padahal kontainernya sudah Up.** Ternyata webserver baru siap setelah migrasi database, pembuatan user, dan scheduler selesai. Saya menandai kesiapannya dari baris `Listening at` pada log Airflow, lalu mendokumentasikannya sebagai peringatan di README.
- **Beberapa baris audit data quality menampilkan `n/a` pada kolom "disisipkan".** Setelah ditelusuri, baris tersebut berasal dari sesi lama sebelum simulator mencatat jurnal injeksi, bukan dari kesalahan pipeline. Pada komputer yang mulai dari nol, baris seperti itu tidak muncul.

## 3. Pembelajaran
Status kontainer "Up" belum berarti sistem siap. Kesiapan harus dibuktikan dari ujung ke ujung: data bertambah di MongoDB, Spark menulis window baru, dan dashboard menampilkan angka yang sama dengan database. Saya juga belajar bahwa reprodusibilitas bukan hanya soal kode yang benar, tetapi juga soal sumber daya. Sistem yang berjalan di satu laptop bisa gagal di laptop lain hanya karena pengaturan memori bawaan.

Dari penggunaan AI, saya belajar bahwa hasil AI tidak bisa diterima begitu saja. Klaim seperti jumlah tes yang lulus atau angka data quality harus dicek ulang dengan menjalankan sistem, karena pada laporan sebelumnya ada klaim "46 tes lulus" yang ternyata 42 lulus dan 4 dilewati. Mengarahkan dan memverifikasi AI tetap membutuhkan pemahaman tentang cara kerja setiap komponen.
