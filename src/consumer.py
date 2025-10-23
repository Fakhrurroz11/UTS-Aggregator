import asyncio
import logging
from .storage import get_storage
from .models import Event

# Konfigurasi Logging (sama seperti di storage.py)
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

async def process_events_task(queue: asyncio.Queue):
    storage = get_storage()
    logging.info("Consumer task started, waiting for events...")
    while True:
        try:
            event_model: Event = await queue.get()
            event_dict = event_model.model_dump() # Konversi Pydantic model ke dict
            topic = event_dict['topic']
            event_id = event_dict['event_id']

            logging.info(f"Processing event: topic={topic}, event_id={event_id}")

            # Cek duplikasi & update statistik duplikat (jika ada)
            is_dup = await storage.is_duplicate(topic, event_id)

            if not is_dup:
                # --- Simulasi Proses Event ---
                # Di sini Anda bisa menambahkan logika pemrosesan event jika perlu
                # Contoh: print(f"Processing payload: {event_dict['payload']}")
                await asyncio.sleep(0.01) # Simulasi waktu proses kecil
                # ---------------------------

                # Simpan event unik & update statistik unik
                await storage.store_unique_event(event_dict)
                logging.info(f"Successfully processed unique event: topic={topic}, event_id={event_id}")
            else:
                # Logika sudah ditangani di dalam is_duplicate
                pass

            queue.task_done() # Tandai event selesai diproses dari antrian

        except asyncio.CancelledError:
            logging.info("Consumer task cancelled.")
            break
        except Exception as e:
            logging.error(f"Error processing event: {e}", exc_info=True)
            # Mungkin perlu strategi retry atau memindahkan event ke 'dead letter queue'
            # Untuk tugas ini, kita log error dan lanjut
            if 'queue' in locals() and 'event_model' in locals():
                 try:
                    queue.task_done() # Pastikan task_done dipanggil meski error
                 except ValueError:
                     pass # task_done mungkin sudah dipanggil atau queue kosong

        await asyncio.sleep(0.001) # Hindari loop sibuk jika queue kosong
