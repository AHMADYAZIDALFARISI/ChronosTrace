# Mulai dengan ChronosTrace

Gunakan Rust 1.88 atau lebih baru dari direktori utama repositori. Contoh ini
tidak membutuhkan akun, kunci API, atau koneksi ke model setelah build.

```sh
cargo build --locked -p chronostrace-cli
export PATH="$PWD/target/debug:$PATH"
rekaman=tests/fixtures/valid_llm_mcp_workflow.ctrace
chronostrace doctor --cassette "$rekaman"
chronostrace verify --cassette "$rekaman" --require-scrubbed --rescan
chronostrace timeline --cassette "$rekaman" --html > timeline.html
```

Buka berkas HTML secara lokal. Pilih langkah pertama dan ikuti tautan ke
langkah kedua. Keduanya mencatat latensi 24 dan 15 milidetik.

```sh
chronostrace fork --cassette "$rekaman" --scope all --step 0 --latency-ms 25 --output simulasi.ctrace
chronostrace gate --baseline "$rekaman" --candidate simulasi.ctrace --max-latency-ms 39
```

Hasil yang diharapkan adalah kode keluar 2 dengan alasan `latency_budget`.
Cabang simulasi membutuhkan 40 ms. Ubah batas menjadi 40 untuk melihat tes
lulus. Perintah `fork` menolak nama berkas yang sudah dipakai.

Untuk rekaman pribadi, simpan hasil di lokasi aman dan periksa isinya sebelum
berbagi. Pemindaian otomatis bisa melewatkan data pribadi. Lihat
[panduan lengkap](../guides/offline-lab.md) untuk membuat tes, memeriksa
beberapa rekaman sekaligus, serta mencadangkan dan memulihkan rekaman.
