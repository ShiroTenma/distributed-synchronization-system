# Dokumentasi Arsitektur Sistem

Dokumen ini menjelaskan komponen utama arsitektur sistem terdistribusi yang diimplementasikan.

## 1. Konsensus Raft
Raft digunakan untuk mencapai konsensus di seluruh node dalam klaster guna memastikan konsistensi data yang kuat.
- **Leader Election:** Node akan melakukan pemilihan pemimpin (leader) jika tidak ada leader yang aktif atau heartbeat berhenti diterima.
- **Log Replication:** Leader bertanggung jawab menerima perubahan (write) dan mereplikasikannya ke seluruh node follower.
- **State Machine:** Perubahan data hanya diterapkan setelah mayoritas node mengonfirmasi penerimaan log (quorum).

## 2. Protokol MESI (Cache Coherence)
Protokol MESI (Modified, Exclusive, Shared, Invalid) digunakan untuk menjaga koherensi data pada cache lokal setiap node.
- **Modified (M):** Data di cache telah dimodifikasi dan belum disinkronkan ke storage utama.
- **Exclusive (E):** Data hanya ada di cache saat ini dan bersih (sama dengan storage).
- **Shared (S):** Data ada di beberapa cache node lain dan bersih.
- **Invalid (I):** Data di cache saat ini sudah tidak valid lagi dan harus diambil ulang jika diperlukan.

## 3. Consistent Hashing
Digunakan untuk mendistribusikan kunci data ke berbagai node secara efisien dan seimbang.
- Meminimalkan perpindahan data (re-sharding) saat ada penambahan atau pengurangan node dalam klaster.
- Memastikan beban kerja (workload) terdistribusi secara merata di antara semua node aktif.

## 4. Lapisan Keamanan (Security Layer)
Sistem ini mengimplementasikan beberapa mekanisme keamanan:
- **Enkripsi Data:** Data sensitif dienkripsi menggunakan pustaka `cryptography` sebelum disimpan atau dikirim melalui jaringan.
- **Autentikasi:** Verifikasi identitas node menggunakan kunci rahasia (shared secret) atau token.
- **Integritas Pesan:** Penggunaan hashing untuk memastikan pesan tidak dimodifikasi selama transmisi.
