import requests
import uuid
import random
import time
from datetime import datetime, timezone
import json

AGGREGATOR_URL = "http://localhost:8080/publish"

# --- Konfigurasi Tes ---
TOTAL_EVENTS = 5000
NUM_UNIQUE = 4000 # 4000 event unik
# Sisanya (5000 - 4000 = 1000) akan duplikat
# 1000 duplikat / 5000 total = 20%
# -------------------------

def generate_event(topic: str, source: str, event_id: str = None, payload_extra: dict = None) -> dict:
    """Helper untuk membuat event."""
    if event_id is None:
        event_id = str(uuid.uuid4())
    payload = {"message": f"Event from {source}", "random_val": random.randint(1, 100)}
    if payload_extra:
        payload.update(payload_extra)
    
    return {
        "topic": topic,
        "event_id": event_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "payload": payload
    }

def run_stress_test():
    print(f"Mempersiapkan {TOTAL_EVENTS} events ({NUM_UNIQUE} unik, {TOTAL_EVENTS - NUM_UNIQUE} duplikat)...")
    events = []
    
    # 1. Buat event unik
    unique_ids = [str(uuid.uuid4()) for _ in range(NUM_UNIQUE)]
    for i in range(NUM_UNIQUE):
        events.append(generate_event(
            topic="stress_topic", 
            source="stresser_unique", 
            event_id=unique_ids[i], 
            payload_extra={"seq": i}
        ))
        
    # 2. Buat event duplikat (gunakan lagi 1000 ID pertama)
    num_duplicates = TOTAL_EVENTS - NUM_UNIQUE
    for i in range(num_duplicates):
        events.append(generate_event(
            topic="stress_topic", 
            source="stresser_duplicate", 
            event_id=unique_ids[i % NUM_UNIQUE], # Ambil ID unik secara berulang
            payload_extra={"seq": i, "is_duplicate": True}
        ))

    print(f"Total events disiapkan: {len(events)}. Mengirim ke {AGGREGATOR_URL}...")
    
    # Acak urutan event agar lebih realistis
    random.shuffle(events)
    
    # Kirim semua event dalam satu batch besar
    try:
        start_time = time.time()
        # Kirim sebagai JSON array (batch)
        response = requests.post(AGGREGATOR_URL, data=json.dumps(events), headers={"Content-Type": "application/json"}, timeout=60)
        end_time = time.time()
        
        response.raise_for_status() # Cek jika ada error HTTP (4xx atau 5xx)
        
        print("\n--- STRESS TEST SELESAI ---")
        print(f"Berhasil mengirim {len(events)} events dalam {end_time - start_time:.2f} detik.")
        print(f"Response Server: {response.json()}")
        
    except requests.exceptions.RequestException as e:
        print(f"\n--- ERROR STRESS TEST ---")
        print(f"Gagal mengirim events: {e}")
    except Exception as e:
        print(f"\nTerjadi error tak terduga: {e}")

if __name__ == "__main__":
    # Beri jeda singkat agar kita siap
    print("Siap menjalankan stress test. Pastikan aggregator berjalan di localhost:8080.")
    print("Mulai dalam 3 detik...")
    time.sleep(3)
    run_stress_test()
