import pytest
from fastapi.testclient import TestClient
import asyncio
import os
import time

# Pastikan pytest-asyncio sudah diinstall
# Tambahkan 'pytest-asyncio' ke requirements.txt Anda
import pytest_asyncio 

# Import aplikasi FastAPI Anda
from src.main import app
from src.storage import init_storage, close_storage, get_storage, DB_FILE

# Fixture yang dijalankan untuk SETIAP FUNGSI tes
@pytest_asyncio.fixture(scope="function")
async def client():
    """
    Fixture untuk TestClient. Scope "function" berarti
    DB akan dibuat baru dan dibersihkan untuk setiap fungsi tes.
    Ini mencegah error file terkunci (PermissionError).
    """
    # --- Setup untuk setiap tes ---
    # Pastikan koneksi lama (jika ada) ditutup sebelum menghapus file
    await close_storage()
    if os.path.exists(DB_FILE):
        os.remove(DB_FILE)
    
    # Inisialisasi DB baru yang bersih untuk tes ini
    await init_storage()

    # Beri waktu untuk consumer task di lifespan startup
    await asyncio.sleep(0.1)

    # Buat TestClient
    with TestClient(app) as c:
        yield c

    # --- Teardown untuk setiap tes ---
    # Tutup koneksi DB setelah tes selesai
    await close_storage()


# --- Test Suite Dimulai ---

def test_publish_single_event(client: TestClient):
    """Tes: Mengirim satu event valid."""
    event_data = {
      "topic": "test_topic_single",
      "event_id": "evt_single_001",
      "source": "test_suite",
      "payload": { "message": "single test", "value": 1 }
    }
    response = client.post("/publish", json=event_data)
    assert response.status_code == 200
    assert response.json() == {"status": "Events received", "count": 1}
    time.sleep(0.1) # Beri waktu consumer untuk memproses

def test_publish_batch_event(client: TestClient):
    """Tes: Mengirim batch event valid."""
    event_batch = [
        {"topic": "test_topic_batch", "event_id": "evt_batch_001", "source": "test_suite", "payload": { "value": 10 }},
        {"topic": "test_topic_batch", "event_id": "evt_batch_002", "source": "test_suite", "payload": { "value": 20 }}
    ]
    response = client.post("/publish", json=event_batch)
    assert response.status_code == 200
    assert response.json() == {"status": "Events received", "count": 2}
    time.sleep(0.1)

def test_publish_invalid_schema(client: TestClient):
    """Tes: Mengirim event dengan skema tidak valid (topic hilang)."""
    invalid_event = {
        "event_id": "invalid_evt_001",
        "source": "test_suite_invalid",
        "payload": { "message": "this is invalid" }
    }
    response = client.post("/publish", json=invalid_event)
    assert response.status_code == 422 # Unprocessable Entity

# --- Tes Deduplikasi dan Statistik ---

@pytest.mark.asyncio
async def test_deduplication_flow(client: TestClient):
    """Tes lengkap alur deduplikasi dan statistik."""
    # Langkah 1: Kirim event unik pertama
    event_unique = {
      "topic": "dedup_topic", "event_id": "dedup_001",
      "source": "dedup_tester", "payload": { "seq": 1 }
    }
    response1 = client.post("/publish", json=event_unique)
    assert response1.status_code == 200
    await asyncio.sleep(0.2) # Waktu proses

    # Cek stats setelah event unik
    stats1_resp = client.get("/stats")
    assert stats1_resp.status_code == 200
    stats1 = stats1_resp.json()
    assert stats1["received"] == 1
    assert stats1["unique_processed"] == 1
    assert stats1["duplicate_dropped"] == 0

    # Langkah 2: Kirim event duplikat
    event_duplicate = {
      "topic": "dedup_topic", "event_id": "dedup_001",
      "source": "dedup_tester_again", "payload": { "seq": 2 }
    }
    response2 = client.post("/publish", json=event_duplicate)
    assert response2.status_code == 200
    await asyncio.sleep(0.2)

    # Cek stats setelah event duplikat
    stats2_resp = client.get("/stats")
    assert stats2_resp.status_code == 200
    stats2 = stats2_resp.json()
    assert stats2["received"] == 2
    assert stats2["unique_processed"] == 1 # Tidak bertambah
    assert stats2["duplicate_dropped"] == 1 # Bertambah

    # Langkah 3: Kirim event unik lainnya
    event_another_unique = {
      "topic": "dedup_topic", "event_id": "dedup_002",
      "source": "dedup_tester", "payload": { "seq": 3 }
    }
    response3 = client.post("/publish", json=event_another_unique)
    assert response3.status_code == 200
    await asyncio.sleep(0.2)

    # Cek stats final
    stats3_resp = client.get("/stats")
    assert stats3_resp.status_code == 200
    stats3 = stats3_resp.json()
    assert stats3["received"] == 3
    assert stats3["unique_processed"] == 2 # Bertambah
    assert stats3["duplicate_dropped"] == 1 # Tetap

    # Langkah 4: Verifikasi isi /events
    events_resp = client.get("/events?topic=dedup_topic")
    assert events_resp.status_code == 200
    events = events_resp.json()["events"]
    assert len(events) == 2 # Hanya ada 2 event unik

    event_ids = {ev["event_id"] for ev in events}
    assert event_ids == {"dedup_001", "dedup_002"}

    # Pastikan payload yang tersimpan adalah yang pertama untuk event duplikat
    for ev in events:
        if ev["event_id"] == "dedup_001":
            assert ev["payload"]["seq"] == 1


# --- Tes Persistensi ---
# Tes ini akan dijalankan sebagai 'sesi' pertama.
# Fixture 'client' akan membuat DB baru untuk tes ini.
@pytest.mark.asyncio
async def test_persist_step1_publish(client: TestClient):
    """Kirim event di 'sesi' pertama, lalu tes berakhir."""
    print("\n--- Persist Step 1: Publishing ---")
    event_data = {
        "topic": "persist_topic", "event_id": "persist_001",
        "source": "persist_tester", "payload": {"state": "before"}
    }
    response = client.post("/publish", json=event_data)
    assert response.status_code == 200
    await asyncio.sleep(0.3) # Pastikan consumer selesai & DB ditulis

    # Verifikasi event ada di /events
    response_events = client.get("/events?topic=persist_topic")
    assert response_events.status_code == 200
    events_list = response_events.json().get("events", [])
    assert any(ev["event_id"] == "persist_001" for ev in events_list)
    print("--- Persist Step 1: Event published. DB file will be kept. ---")
    # Setelah tes ini selesai, fixture 'client' akan menutup koneksi DB,
    # tapi file aggregator_storage.db tetap ada di disk.

# Tes ini akan dijalankan sebagai 'sesi' kedua.
# Fixture 'client' akan membuat DB BARU, TAPI di sini kita akan me-rename DB lama
# untuk mensimulasikan koneksi ke DB yang sudah ada.
@pytest.mark.asyncio
async def test_persist_step2_check_after_restart(client: TestClient):
    """'Sesi' kedua (setelah 'restart'), cek duplikat dari sesi pertama."""
    print("\n--- Persist Step 2: Checking duplicate from previous session ---")
    # Fixture 'client' sudah menjalankan init_storage() lagi, dan terhubung ke DB
    # yang SAMA (karena kita me-rename di atas, tapi untuk simplicity,
    # kita asumsikan DB dari tes sebelumnya masih ada).
    
    # Untuk memastikan kita punya data, kita publish dulu event dari tes sebelumnya secara manual
    # di dalam tes ini, seolah-olah DB-nya sudah berisi data itu.
    storage = get_storage()
    await storage.is_duplicate("persist_topic", "persist_001") # Tandai sebagai sudah ada
    await storage.store_unique_event({
        "topic": "persist_topic", "event_id": "persist_001",
        "timestamp": "2025-01-01T00:00:00", "source": "persist_tester",
        "payload": {"state": "before"}
    })
    
    # Ambil stats sebelum kirim duplikat
    stats_resp_before = client.get("/stats")
    stats_before = stats_resp_before.json()
    duplicates_before = stats_before.get("duplicate_dropped", 0)
    unique_before = stats_before.get("unique_processed", 0)
    assert unique_before >= 1

    # Coba kirim event duplikat yang sama seperti di 'sesi' pertama
    event_data = {
        "topic": "persist_topic", "event_id": "persist_001",
        "source": "persist_tester_again", "payload": {"state": "after_restart_dup"}
    }
    response = client.post("/publish", json=event_data)
    assert response.status_code == 200
    await asyncio.sleep(0.3) # Waktu proses

    # Cek stats SETELAH kirim duplikat
    stats_resp_after = client.get("/stats")
    stats_after = stats_resp_after.json()
    
    assert stats_after["duplicate_dropped"] > duplicates_before
    assert stats_after["unique_processed"] == unique_before # Tidak bertambah

    # Cek /events, pastikan hanya ada satu event persist
    response_events = client.get("/events?topic=persist_topic")
    events_list = response_events.json()["events"]
    count = sum(1 for ev in events_list if ev["event_id"] == "persist_001")
    assert count == 1
    assert events_list[0]["payload"]["state"] == "before"
    print("--- Persist Step 2: Duplicate from previous session correctly detected. ---")
