# Dokumentasi Arsitektur Sistem Terdistribusi

Dokumen ini menjelaskan desain arsitektur, interaksi komponen, dan detail algoritma sistem sinkronisasi terdistribusi yang diimplementasikan.

---

## 1. Arsitektur Komponen (Mermaid Diagram)

Sistem ini terdiri dari klaster multi-node peer-to-peer. Setiap node bertindak sebagai pelayan mandiri yang melayani permintaan klien, mereplikasi status konsensus, mengarahkan data antrean, menjaga konsistensi cache, dan merekam metrik kinerja.

```mermaid
graph TD
    Client[Client / Benchmark Runner] -->|Encrypted HTTP + X-Node-Role| BaseNode1[Base Node 1 API :8001]
    Client -->|Encrypted HTTP + X-Node-Role| BaseNode2[Base Node 2 API :8002]
    Client -->|Encrypted HTTP + X-Node-Role| BaseNode3[Base Node 3 API :8003]

    subgraph Node1 [Node 1 Process]
        BaseNode1 --> RBAC1[RBAC Middleware]
        RBAC1 --> MP1[Message Passing & Encryption]
        RBAC1 --> LM1[Lock Manager]
        RBAC1 --> QN1[Queue Node]
        RBAC1 --> CN1[Cache Node]
        RBAC1 --> Metrics1[Metrics Collector]
        
        LM1 <--> Raft1[(Raft Consensus)]
        QN1 <--> CH1[Consistent Hashing]
    end

    subgraph Node2 [Node 2 Process]
        BaseNode2 --> RBAC2[RBAC Middleware]
        RBAC2 --> MP2[Message Passing & Encryption]
        RBAC2 --> LM2[Lock Manager]
        RBAC2 --> QN2[Queue Node]
        RBAC2 --> CN2[Cache Node]
        RBAC2 --> Metrics2[Metrics Collector]
        
        LM2 <--> Raft2[(Raft Consensus)]
        QN2 <--> CH2[Consistent Hashing]
    end

    subgraph ClusterSync [Cluster Synchronization & Network]
        Raft1 <-->|Raft RPCs: RequestVote/AppendEntries| Raft2
        CN1 <-->|MESI Cache Invalidation| CN2
        QN1 <-->|Queue Partition Forwarding| QN2
    end
```

---

## 2. Distributed Lock Manager (Raft Consensus)

Lock Manager bertugas menyediakan mekanisme penguncian bersama (Shared Lock/S) dan penguncian eksklusif (Exclusive Lock/X). Untuk menjaga konsistensi state lock secara global di seluruh node, diimplementasikan algoritma **Raft Consensus**:
*   **Leader Election:** Ketika node mendeteksi tidak adanya heartbeat dari leader melebihi batas *election timeout* acak (2.0s - 4.0s), node akan bertransisi menjadi kandidat dan meminta suara dari peer lainnya.
*   **Log Replication:** Setiap operasi `LOCK` atau `RELEASE` hanya dapat diajukan (propose) melalui leader node. Leader akan menuliskan perintah ke log lokal lalu mengirim RPC `AppendEntries` ke follower.
*   **Quorum Verification:** Setelah mayoritas node (quorum) berhasil menuliskan log ke disk lokal masing-masing, leader akan menandai entri tersebut sebagai *committed* dan menerapkan perubahan tersebut ke *State Machine* (Lock Manager lokal).

### Kebijakan Penguncian (Locking Policies):
1.  **Exclusive (X) Lock:** Hanya satu klien yang dapat memegangnya pada satu waktu. Tidak ada klien lain yang diperbolehkan memegang Shared (S) lock pada sumber daya yang sama.
2.  **Shared (S) Lock:** Beberapa klien dapat memegang kunci baca secara bersamaan.
3.  **Deadlock Prevention:** Jika lock tidak dapat diperoleh dalam jangka waktu tertentu, operasi akan dibatalkan melalui mekanisme timeout pengunduran diri secara berkala untuk menghindari starvation.

---

## 3. Distributed Queue System (Consistent Hashing & At-Least-Once Guarantee)

Antrean terdistribusi membagi beban pesan ke beberapa node berdasarkan struktur **Consistent Hashing**:
*   **Hash Ring:** Setiap node API ditambahkan ke ring hashing virtual bersama dengan beberapa virtual replika (untuk menjaga distribusi beban yang seimbang).
*   **Data Partitioning:** Ketika pesan dikirimkan (`enqueue`), kunci topik di-hash untuk menentukan node penanggung jawab (target). Jika target adalah node lain, pesan akan langsung diarahkan (forwarded).
*   **At-Least-Once Delivery & Recovery:**
    1.  Saat pesan diambil (`dequeue`), pesan tersebut dipindahkan ke memori unacknowledged (`unacked`) lokal dan waktu pengambilannya dicatat.
    2.  Pesan tetap berada di memori `unacked` hingga klien memanggil endpoint `/queue/ack`.
    3.  Tugas latar belakang (`_retry_unacked`) secara berkala (setiap 30 detik) memeriksa pesan unacked. Jika terjadi timeout (pesan tidak di-ACK oleh konsumen), pesan dikembalikan ke antrean utama untuk dikonsumsi ulang.
    4.  Seluruh state antrean dan metadata unacked disimpan secara persisten di berkas berkala JSON `storage/queue_{node_id}.json` untuk pemulihan dari kegagalan node crash.

---

## 4. Distributed Cache Coherence (Protokol MESI)

Untuk memaksimalkan performa pembacaan data, setiap node mengelola cache lokal menggunakan implementasi protokol **MESI**:
*   **Modified (M):** Nilai lokal telah diubah (write) dan node peer telah diberi tahu untuk menandai data mereka sebagai *Invalid*. Ini adalah satu-satunya salinan valid di klaster.
*   **Exclusive (E):** Data hanya ada pada cache node saat ini dan isinya bersih (sinkron dengan storage utama).
*   **Shared (S):** Data juga ada di cache node lain dan isinya bersih.
*   **Invalid (I):** Data di cache lokal tidak valid dan harus diambil dari peer terdekat pada pembacaan berikutnya.

### Transisi Status Cache:
*   **Read Hit:** Mengambil langsung dari memori lokal (jika state M, E, atau S).
*   **Read Miss / Invalid (I):** Node mengirim pesan pembacaan lokal (`/cache/read_local`) ke peer terdekat. Jika ditemukan, status cache bertransisi menjadi **Shared (S)**.
*   **Write Operation:** Node lokal memperbarui datanya ke state **Modified (M)** dan secara paralel mengirimkan permintaan invalidasi (`/cache/invalidate`) ke seluruh peer untuk memaksa transisi data mereka menjadi status **Invalid (I)**.
*   **Cache Eviction (LRU):** Jika kapasitas cache terlampaui, entri data terlama dibuang menggunakan struktur `OrderedDict` Python.

---

## 5. Security & Encrypted Message Passing

Lapisan keamanan didesain untuk mencegah serangan penyadapan dan manipulasi data inter-node:
*   **End-to-End Encryption:** Semua transmisi API (baik payload Raft, Queue, maupun Cache) dienkripsi menggunakan pustaka `cryptography` dengan algoritma **Fernet symmetric encryption** berbasis kunci rahasia bersama (shared secret).
*   **Role-Based Access Control (RBAC):** Middleware FastAPI/aiohttp memproses permintaan masuk, mendekripsi pesan, dan memvalidasi peran (`X-Node-Role` seperti `raft`, `queue`, `cache`, atau `client`). Permintaan tanpa peran yang valid akan diblokir dengan kode status HTTP `403 Forbidden`.
*   **Health and Metrics Access:** Khusus untuk pemantauan server `/health` dan `/metrics`, middleware mengizinkan bypass untuk memudahkan integrasi dengan Prometheus atau visualisasi visual tanpa membagikan kunci rahasia klaster.

---

## 6. Performance Monitoring & Metrics

Setiap node melacak aktivitas operasionalnya secara mandiri menggunakan `MetricsCollector`.
Data yang dikumpulkan meliputi:
*   Jumlah keberhasilan penguncian dan timeout deadlock.
*   Statistik hit/miss cache MESI serta performa invalidasi.
*   Rata-rata latensi pemrosesan internal (Average, Minimum, dan Maximum latency dalam milidetik).
*   Volume throughput operasi per detik (Requests/second).
*   Statistik pemisahan antrean lokal vs pesan yang diteruskan.
