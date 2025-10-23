UTS Sistem Terdistribusi: Pub-Sub Log Aggregator
Proyek ini adalah implementasi layanan log aggregator berbasis Publish-Subscribe untuk Ujian Tengah Semester (UTS) mata kuliah Sistem Terdistribusi. Layanan ini dibuat menggunakan Python (FastAPI), berjalan di dalam Docker, dan dirancang untuk memenuhi spesifikasi tugas.

Fokus utama layanan ini adalah menerima event (log) dari publisher, memprosesnya secara asinkron, dan memastikan idempotency (tidak memproses event yang sama dua kali) melalui deduplikasi yang persisten menggunakan SQLite.

Fitur Utama
API (FastAPI): Menyediakan endpoint untuk /publish, /events, dan /stats.

Asinkron: Menggunakan asyncio.Queue sebagai message broker internal (in-memory) dan background task sebagai consumer untuk memisahkan penerimaan (ingestion) dari pemrosesan (processing).

Idempotency & Deduplikasi: Memastikan setiap event dengan (topic, event_id) yang sama hanya diproses dan disimpan satu kali.

Persistensi: Menggunakan SQLite (aggregator_storage.db) untuk menyimpan event yang telah diproses dan ID event. Data ini tetap ada (persisten) bahkan jika container di-restart, mencegah pemrosesan ulang setelah kegagalan.

Observability: Menyediakan endpoint /stats untuk memantau jumlah event yang diterima, diproses (unik), dan diduplikasi.

Containerized: Siap dijalankan menggunakan Docker (wajib) dan Docker Compose (bonus).

Teknologi yang Digunakan
Python 3.11+

FastAPI & Uvicorn

Pydantic (untuk validasi model)

aiosqlite (untuk akses DB asinkron)

pytest & pytest-asyncio (untuk unit testing)

Docker & Docker Compose

Endpoint API
1. POST /publish
Menerima satu atau batch event untuk diproses.

URL: /publish

Metode: POST

Body (Single Event):

JSON

{
  "topic": "string",
  "event_id": "string-unik",
  "timestamp": "ISO8601_string",
  "source": "string",
  "payload": { "key": "value" }
}
Body (Batch Events):

JSON

[
  { "topic": "topic1", "event_id": "id1", ... },
  { "topic": "topic2", "event_id": "id2", ... }
]
Respon Sukses (200 OK):

JSON

{
  "status": "Events received",
  "count": 1
}
2. GET /events
Mengambil daftar event unik yang telah berhasil diproses, diurutkan dari yang terbaru.

URL: /events

Metode: GET

Query Parameter (Opsional):

topic (string): Memfilter event berdasarkan topik.

Contoh Request: GET http://localhost:8080/events?topic=test_log

Respon Sukses (200 OK):

JSON

{
  "events": [
    {
      "topic": "test_log",
      "event_id": "event_001",
      "timestamp": "2025-10-21T13:55:00Z",
      "source": "sensor_A",
      "payload": { "temp": 25.5, "unit": "C" }
    }
  ]
}
3. GET /stats
Menampilkan statistik agregat dari aggregator.

URL: /stats

Metode: GET

Respon Sukses (200 OK):

JSON

{
  "received": 5,
  "unique_processed": 3,
  "duplicate_dropped": 2,
  "uptime_seconds": 120,
  "topics": ["logs", "metrics", "system_alert"]
}
Cara Menjalankan (Instruksi Wajib)
Prasyarat
Docker Desktop atau Docker Engine terinstall dan berjalan.

Opsi 1: Menjalankan dengan Docker (Wajib)
Perintah ini akan membangun image uts-aggregator dan menjalankannya sebagai container tunggal.

Build Image:

Bash

docker build -t uts-aggregator .
Run Container:

Bash

# -d menjalankan di background
# -p 8080:8080 memetakan port host ke container
# --name memberinya nama yang mudah
# --rm otomatis menghapus container saat di-stop
docker run -d -p 8080:8080 --name aggregator-app --rm uts-aggregator
Akses Aplikasi: Aplikasi sekarang berjalan di http://localhost:8080. Anda bisa mengujinya dengan curl atau Postman.

Melihat Log (Opsional):

Bash

docker logs -f aggregator-app
Menghentikan Container:

Bash

docker stop aggregator-app
Opsi 2: Menjalankan dengan Docker Compose (Bonus)
Perintah ini akan membangun dan menjalankan kedua service: aggregator (server) dan publisher (client simulasi).

Build dan Run Services: (Jalankan dari direktori root proyek)

Bash

docker-compose up --build
(Opsional: tambahkan -d untuk menjalankannya di background)

Amati Log: Anda akan melihat log dari uts_aggregator_service dan uts_publisher_client secara bersamaan. Publisher akan menunggu 10 detik, lalu mengirim beberapa event (termasuk duplikat) ke aggregator. Aggregator akan memprosesnya dan mencatat deteksi duplikat.

Akses Aplikasi: Aggregator tetap bisa diakses di http://localhost:8080 (untuk cek /stats atau /events).

Menghentikan Services: Tekan Ctrl + C di terminal. Untuk membersihkan container dan network:

Bash

docker-compose down
Menjalankan Unit Tests
Pastikan Anda berada di direktori root proyek.

Setup virtual environment (jika belum):

Bash

python -m venv venv
.\venv\Scripts\Activate.ps1
Install dependensi (termasuk pytest dan pytest-asyncio):

Bash

pip install -r requirements.txt
Jalankan tes:

Bash

python -m pytest -v


LINK VIDEO 
https://youtu.be/WbbJXnTMjfA
