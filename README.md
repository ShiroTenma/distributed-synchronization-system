# Tugas 3 Sistem Terdistribusi

Sistem ini mengimplementasikan konsensus Raft, protokol koherensi cache MESI, Consistent Hashing untuk distribusi data, dan lapisan keamanan.

## Persiapan
- Pastikan Docker dan Docker Compose sudah terinstal di sistem Anda.
- Copy berkas `.env.example` menjadi `.env` jika ingin melakukan penyesuaian lokal.

## Cara Menjalankan Menggunakan Docker Compose

1. **Build dan Jalankan Klaster:**
   ```bash
   docker-compose up --build
   ```
   Perintah ini akan membangun citra (image) Docker dari `docker/Dockerfile.node` dan menjalankan 3 node (`node1`, `node2`, `node3`) yang saling terhubung.

2. **Memeriksa Log:**
   Anda dapat melihat log dari setiap node secara real-time di terminal tempat Anda menjalankan `docker-compose up`.

3. **Menghentikan Klaster:**
   Gunakan `Ctrl+C` dan kemudian jalankan:
   ```bash
   docker-compose down
   ```

4. **Menjalankan Tes:**
   Untuk menjalankan unit test di dalam container:
   ```bash
   docker-compose run node1 pytest tests/unit
   ```

## Struktur Direktori
- `src/`: Berisi kode sumber aplikasi.
- `docker/`: Berisi Dockerfile untuk build image.
- `tests/`: Berisi skrip pengujian (unit, integrasi, performa).
- `docs/`: Dokumentasi arsitektur sistem.
- `storage/`: Volume lokal yang digunakan untuk persistensi data setiap node.
