# Panduan Penyebaran (Deployment Guide)

Dokumen ini berisi panduan langkah demi langkah untuk melakukan deploy dan menjalankan sistem sinkronisasi terdistribusi secara lokal maupun menggunakan Docker Compose.

---

## Prasyarat (Prerequisites)

Pastikan sistem Anda telah terpasang:
1. **Python 3.8+**
2. **Docker & Docker Compose** (jika menggunakan kontainerisasi)

---

## 1. Konfigurasi Lingkungan (`.env`)

Sebelum menjalankan sistem, salin berkas `.env.example` ke `.env` dan sesuaikan nilainya:

```bash
cp .env.example .env
```

Isi berkas `.env` default:
*   `NODE_ID`: ID unik untuk node saat ini (misal: `node1`).
*   `NODE_PORT`: Port API untuk node (misal: `8001`).
*   `PEER_NODES`: Daftar URL node peer yang dipisahkan koma.
*   `SECRET_KEY`: Kunci rahasia bersama (shared secret) 32-karakter untuk enkripsi pesan.

---

## 2. Penyebaran dengan Docker Compose (Direkomendasikan)

Metode ini akan otomatis membuat klaster terdistribusi berisi 3 node (`node1`, `node2`, `node3`) yang terhubung dalam satu jaringan virtual bridge.

### Langkah-langkah:
1.  Buka terminal di direktori utama proyek.
2.  Jalankan perintah berikut untuk membangun image dan meluncurkan kontainer:
    ```bash
    docker-compose up --build
    ```
3.  Untuk menghentikan klaster, tekan `Ctrl+C` atau jalankan:
    ```bash
    docker-compose down
    ```

Node akan berjalan di port host berikut:
*   **Node 1:** `http://localhost:8001`
*   **Node 2:** `http://localhost:8002`
*   **Node 3:** `http://localhost:8003`

---

## 3. Penyebaran Lokal Secara Manual

Jika Anda ingin menjalankan node langsung di mesin lokal tanpa Docker:

### Langkah-langkah:
1.  Buat Virtual Environment Python dan aktifkan:
    ```bash
    python -m venv venv
    # Di Windows:
    .\venv\Scripts\activate
    # Di Linux/macOS:
    source venv/bin/activate
    ```
2.  Pasang dependensi:
    ```bash
    pip install -r requirements.txt
    ```
3.  Buka 3 terminal berbeda untuk menjalankan 3 node terpisah secara manual:

    *   **Terminal 1 (Node 1):**
        ```bash
        $env:NODE_ID="node1"; $env:PORT="8001"; $env:PEER_NODES="http://localhost:8002,http://localhost:8003"; python src/nodes/base_node.py
        ```
    *   **Terminal 2 (Node 2):**
        ```bash
        $env:NODE_ID="node2"; $env:PORT="8002"; $env:PEER_NODES="http://localhost:8001,http://localhost:8003"; python src/nodes/base_node.py
        ```
    *   **Terminal 3 (Node 3):**
        ```bash
        $env:NODE_ID="node3"; $env:PORT="8003"; $env:PEER_NODES="http://localhost:8001,http://localhost:8002"; python src/nodes/base_node.py
        ```

---

## 4. Pengujian & Verifikasi

### Pemeriksaan Kesehatan (Health Check):
Gunakan `curl` atau buka di browser:
```bash
curl http://localhost:8001/health
```
Respons yang diharapkan:
```json
{"status": "healthy", "node_id": "node1"}
```

### Pemantauan Kinerja (Metrics):
Anda dapat melihat status kerja dan performa node (seperti cache hits/misses, latensi lock, throughput) melalui endpoint `/metrics`:
```bash
curl http://localhost:8001/metrics
```

---

## 5. Menjalankan Unit Test

Unit test digunakan untuk menguji validitas algoritma konsensus Raft secara lokal.
```bash
pytest tests/ -v
```

---

## 6. Menjalankan Uji Beban (Benchmarking)

Guna menguji kinerja throughput, latensi, dan ketahanan klaster di bawah beban tinggi secara paralel:
1.  Pastikan klaster Docker Compose atau 3 node lokal telah berjalan.
2.  Jalankan skrip load testing:
    ```bash
    python benchmarks/load_test_scenarios.py
    ```

Hasil pengujian untuk Lock Manager, Queue, dan Cache (termasuk throughput req/sec serta rata-rata latensi dalam ms) akan dicetak langsung ke konsol.

---

## Pemecahan Masalah (Troubleshooting)

1.  **Port conflict / Bind error:**
    Pastikan tidak ada aplikasi lain yang berjalan di port `8001`, `8002`, atau `8003`.
2.  **Enkripsi Error (Fernet Invalid Token):**
    Pastikan semua node dikonfigurasi dengan nilai `SECRET_KEY` yang **sama** di seluruh lingkungan.
3.  **Masalah Izin Berkas Storage:**
    Klaster menulis data state ke folder `./storage`. Pastikan direktori ini memiliki izin baca dan tulis. Jika terjadi error, hapus berkas-berkas di dalam folder `./storage` untuk mereset state sistem.
