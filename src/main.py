from fastapi import FastAPI, HTTPException, Query
from typing import List, Union, Dict, Any
import asyncio
from datetime import datetime
import time
from contextlib import asynccontextmanager # Pastikan ini diimport

# Import dari modul lokal (gunakan titik di depan)
from .models import Event
from .consumer import process_events_task
from .storage import init_storage, get_storage, close_storage # Tambahkan close_storage

# --- Hapus dictionary stats in-memory ---
# stats = { ... }

# Antrian internal untuk event yang masuk
event_queue = asyncio.Queue()
start_time = time.time() # Waktu mulai aplikasi untuk uptime

# Definisikan lifespan context manager
@asynccontextmanager
async def lifespan(app: FastAPI):
    """Handles startup and shutdown events."""
    # Startup logic
    await init_storage() # Inisialisasi DB saat startup
    # Mulai background task untuk consumer
    consumer_task = asyncio.create_task(process_events_task(event_queue))
    print("Lifespan: Storage initialized and consumer task started.")
    yield # Aplikasi berjalan di sini
    # Shutdown logic
    print("Lifespan: Shutting down...")
    consumer_task.cancel() # Minta consumer task berhenti
    try:
        await consumer_task # Tunggu sampai benar-benar berhenti atau di-cancel
    except asyncio.CancelledError:
        print("Lifespan: Consumer task successfully cancelled.")
    except Exception as e:
        print(f"Lifespan: Error waiting for consumer task cancellation: {e}")
    await close_storage() # Tutup koneksi DB saat shutdown
    print("Lifespan: Shutdown complete.")

# Gunakan lifespan di FastAPI app
app = FastAPI(lifespan=lifespan)

# --- Hapus @app.on_event("startup") yang lama ---
# @app.on_event("startup") ...

@app.post("/publish")
async def publish_event(events: Union[Event, List[Event]]):
    """Receives one or a list of events and puts them into the queue."""
    if isinstance(events, Event):
        events = [events] # Ubah single event jadi list

    storage = get_storage()
    # Update counter 'received' di database sekali untuk seluruh batch
    await storage.update_received_count(len(events))

    # Masukkan semua event ke queue
    for event in events:
        # Validasi Pydantic sudah otomatis dilakukan oleh FastAPI
        await event_queue.put(event)
        # Kita tidak update stats['topics'] di sini lagi, ambil dari DB di /stats

    print(f"Published {len(events)} events to queue.") # Log sederhana
    return {"status": "Events received", "count": len(events)}

@app.get("/events")
async def get_events(topic: str = Query(None, description="Filter events by topic")):
    """Retrieves unique processed events, optionally filtered by topic."""
    storage = get_storage()
    # Mengambil event unik dari storage berdasarkan topic (jika ada)
    processed_events = await storage.get_unique_events(topic)
    return {"events": processed_events}

@app.get("/stats")
async def get_stats():
    """Retrieves current processing statistics."""
    storage = get_storage()
    # Ambil statistik utama (received, unique, duplicate) dari storage
    current_stats = await storage.get_stats()
    # Ambil daftar topik unik dari storage
    distinct_topics = await storage.get_distinct_topics()

    # Hitung uptime secara dinamis
    current_stats["uptime_seconds"] = int(time.time() - start_time)
    current_stats["topics"] = distinct_topics # Gunakan daftar topik dari DB

    return current_stats

# Bagian untuk menjalankan Uvicorn secara langsung (opsional, bagus untuk development)
if __name__ == "__main__":
    import uvicorn
    # Tidak perlu init_storage() di sini karena sudah ditangani oleh lifespan
    uvicorn.run("src.main:app", host="0.0.0.0", port=8080, reload=True)
    # Hapus reload=True saat membangun Docker image