# Refleksi Individu — 245150301111025 Muhammad Cahyo Bintang

- **Kelompok:** PID-C-002 (Topik 2B: Stasiun Pompa Air)
- **GitHub:** [@mcbintang](https://github.com/mcbintang)
- **Peran:** Storage & Warehouse serta integrasi pipeline
- **Komponen yang dikerjakan:** Struktur repository dan kolaborasi Git, Docker Compose, MySQL master data, desain dan pemuatan star schema, Spark Structured Streaming, backfill historis, serta integrasi dashboard dan pipeline.
- **Bukti Commit Git:** [Riwayat commit repository](https://github.com/mcbintang/PID-C-002/commits/main). Beberapa commit utama: `92595c9`, `3d88a23`, `b6e0a2c`, `0becf2d`, dan `fda21b0`.

## 1. Kontribusi Utama
Pada proyek akhir Topik 2B, saya berkontribusi sejak tahap penataan repository sampai integrasi pipeline secara keseluruhan. Saya merapikan struktur folder dan file utama, mengelola feature branch, melakukan code review, serta menggabungkan hasil pekerjaan anggota ke branch `main`. Saya juga melakukan merge Pull Request kolaborator untuk mengintegrasikan Airflow dan perbaikan audit data quality.

Kontribusi utama saya berada pada bagian storage dan warehouse. Saya merancang skema MySQL `pid2b_dw` yang terdiri atas master data pompa dan sensor, dimensi waktu serta tipe kegagalan, tabel fakta performa per jam, downtime, alert, metrik streaming, dan audit data quality. Skema tersebut dibuat menggunakan pendekatan star schema agar data historis dan hasil pengolahan real-time dapat dianalisis secara lebih terstruktur.

Selain itu, saya mengintegrasikan beberapa layanan melalui `docker-compose.yml`, termasuk MQTT, Kafka, MongoDB, MySQL, simulator, bridge, writer, dan Spark. Saya memastikan setiap service mempunyai dependensi, healthcheck, port, dan volume yang sesuai sehingga pipeline dapat dijalankan secara lokal dengan Docker Compose.

Pada bagian streaming, saya membantu membangun proses Spark Structured Streaming untuk membaca telemetri dari Kafka, menerapkan watermark dan deduplikasi berdasarkan `event_id`, kemudian menghasilkan agregasi window 1 menit dan 10 menit. Proses tersebut juga digunakan untuk mendeteksi kondisi dry-run dan kavitasi secara real-time berdasarkan hubungan antara status pompa, debit, arus motor, tekanan suction, dan fluktuasi debit.

Saya juga mengembangkan generator backfill historis tujuh hari dan membantu menyiapkan skenario gangguan pada beberapa pompa. Data historis tersebut digunakan untuk menguji proses ETL, perhitungan availability, deteksi downtime, serta ketahanan pipeline terhadap data kotor seperti nilai hilang, duplikat, out-of-range, format status yang tidak konsisten, dan sensor stuck.

Terakhir, saya membantu memastikan hasil pengolahan dapat digunakan oleh dashboard. Informasi seperti availability, debit, tekanan, alert, downtime, dan audit data quality disimpan dalam tabel yang dapat dibaca dashboard untuk menampilkan kondisi real-time maupun historis.

## 2. Kendala yang Dihadapi dan Solusi
Kendala pertama muncul pada saat beberapa container berjalan sebelum broker atau database benar-benar siap. Akibatnya, bridge, writer, dan Spark sempat gagal terhubung ke service yang dibutuhkan. Saya mengatasinya dengan menambahkan healthcheck pada broker dan database, kemudian mengatur `depends_on` menggunakan kondisi `service_healthy`. Dengan cara ini, service consumer baru dijalankan setelah dependensinya siap menerima koneksi.

Kendala berikutnya adalah kebutuhan dependensi Python pada container Spark. Image Spark yang digunakan belum menyediakan driver `pymysql` dan `cryptography` yang diperlukan untuk menulis hasil streaming ke MySQL. Membangun ulang image kustom juga membutuhkan waktu dan ruang penyimpanan yang cukup besar. Solusinya adalah memasang dependensi tersebut ke direktori `/tmp/pydeps` saat container berjalan dan menambahkannya ke `PYTHONPATH`.

Saya juga menghadapi masalah karena satu siklus telemetri dikirim melalui beberapa pesan sensor yang terpisah. Data arus motor, debit, dan tekanan suction tidak selalu tiba pada waktu yang persis sama, padahal ketiganya harus dibandingkan untuk mendeteksi dry-run dan kavitasi. Untuk mengatasinya, saya menggunakan window pada Spark dan menyelaraskan waktu pembacaan ke slot lima menit pada proses batch ETL.

Kendala lain adalah kemungkinan data terduplikasi ketika pesan Kafka dikirim ulang atau ETL dijalankan lebih dari satu kali. Saya mengatasinya dengan deduplikasi berdasarkan `event_id` dan penambahan `UNIQUE KEY` pada tabel warehouse, seperti `uq_win`, `uq_alert`, dan `uq_hourly`. Pendekatan ini membuat proses lebih idempoten dan mencegah pengisian fakta yang sama secara berulang.

Selain kendala teknis, saya juga perlu menjaga agar dokumentasi dan deskripsi tugas tetap tersedia bagi anggota kelompok. Karena itu, panduan eksekusi lokal dan arsitektur dibuat terpisah dari deskripsi spesifikasi tugas, sehingga repository tetap mudah dipahami tanpa menghilangkan referensi awal proyek.

## 3. Pembelajaran
Dari proyek ini saya memahami bahwa membangun pipeline data tidak cukup hanya dengan membuat setiap komponen secara terpisah. Komponen-komponen tersebut harus diuji sebagai satu alur mulai dari simulator, MQTT, Kafka, Spark, MongoDB, MySQL, Airflow, sampai dashboard. Masalah pada satu service dapat memengaruhi seluruh pipeline, sehingga pemahaman terhadap integrasi dan urutan startup menjadi sangat penting.

Saya juga belajar bahwa desain warehouse perlu mempertimbangkan kebutuhan analisis sejak awal. Pemisahan antara tabel dimensi, tabel fakta, tabel streaming, dan tabel audit membuat data lebih mudah digunakan untuk laporan historis maupun pemantauan real-time.

Selain itu, data quality harus diperlakukan sebagai bagian inti dari pipeline, bukan sebagai tahap tambahan. Dengan mencatat jumlah data kotor yang disisipkan dan membandingkannya dengan jumlah yang tertangkap, keberhasilan proses pembersihan dapat dibuktikan secara lebih objektif.

Pengalaman ini juga membuat saya lebih memahami pentingnya idempotensi, healthcheck, dan dokumentasi. Pipeline yang dapat berjalan sekali belum tentu siap digunakan kembali. Sistem harus tetap konsisten ketika service dimulai ulang, pesan dikirim ulang, atau proses ETL dijalankan kembali.

Terakhir, saya belajar bahwa penggunaan Git dan pembagian pekerjaan yang jelas sangat membantu dalam proyek kelompok. Feature branch, code review, pull request, dan riwayat commit membuat kontribusi setiap anggota lebih mudah dilacak. Saya juga menggunakan bantuan AI pada beberapa bagian pengembangan, tetapi hasilnya tetap perlu dipahami, diuji, dan diverifikasi agar saya dapat menjelaskan komponen yang saya kerjakan.
