# Stasiun Pompa Air

## Bahasa domain

**Sesi simulator** adalah satu kali simulator berjalan. Memulai ulang simulator menghasilkan sesi baru.

**Siklus pengukuran** adalah satu pengamatan serempak terhadap satu pompa dalam satu sesi. Keempat perangkat melihat kondisi pompa yang sama.

**Pembacaan** adalah hasil pengamatan satu perangkat dalam satu siklus. Pengiriman ulang tetap merujuk pada pembacaan yang sama.

**Gangguan fisik** adalah kondisi operasi pompa, misalnya dry-run atau kavitasi. **Injeksi data kotor** adalah perubahan yang disengaja terhadap pembacaan untuk menguji kualitas data. Keduanya dapat terjadi bersamaan.

**Ground truth simulator** adalah catatan kondisi fisik yang disimulasikan dan injeksi yang benar-benar dilakukan, untuk pembandingan dengan hasil pengamatan telemetri.
