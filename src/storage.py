import aiosqlite
import json
import logging
from typing import Optional, List, Dict, Any
from contextlib import asynccontextmanager
from datetime import datetime # Import datetime

# Konfigurasi Logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

DB_FILE = "aggregator_storage.db" # Nama file database SQLite
_db_conn = None # Global connection (cukup untuk tugas ini)

@asynccontextmanager
async def get_db_cursor():
    """Context manager for obtaining a database connection/cursor."""
    global _db_conn
    if _db_conn is None:
        # Try to reconnect if connection was lost, e.g., after restart simulation
        try:
            _db_conn = await aiosqlite.connect(DB_FILE)
            logging.info(f"Reconnected to database '{DB_FILE}'.")
        except aiosqlite.Error as e:
            logging.error(f"Failed to reconnect to database: {e}")
            raise Exception("Database not initialized or connection lost.")

    # Always ensure connection is valid before yielding
    try:
        # Simple check if connection is active
        await _db_conn.execute("SELECT 1")
    except (aiosqlite.OperationalError, aiosqlite.ProgrammingError, AttributeError):
         logging.warning("Database connection seems closed, attempting to reconnect...")
         try:
             if _db_conn: await _db_conn.close() # Close cleanly if possible
         except: pass # Ignore errors during close
         _db_conn = await aiosqlite.connect(DB_FILE)
         logging.info(f"Reconnected to database '{DB_FILE}'.")
    except Exception as e:
         logging.error(f"Unexpected error checking DB connection: {e}")
         raise

    try:
        yield _db_conn # Yield the connection itself
    except aiosqlite.Error as e:
        logging.error(f"Database error during operation: {e}")
        # Consider rollback if needed, depends on the operation
        # await _db_conn.rollback() # Example rollback
        raise # Re-raise the exception

async def init_storage():
    """Initializes the SQLite database and creates tables if they don't exist."""
    global _db_conn
    try:
        # Close existing connection if any before creating a new one
        if _db_conn:
            await _db_conn.close()
            _db_conn = None
            logging.info("Closed existing database connection before init.")

        _db_conn = await aiosqlite.connect(DB_FILE)
        async with get_db_cursor() as db:
            # Tabel untuk deduplikasi (topic, event_id harus unik)
            await db.execute('''
                CREATE TABLE IF NOT EXISTS processed_ids (
                    topic TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (topic, event_id)
                )
            ''')
            # Tabel untuk menyimpan event unik yang sudah diproses
            await db.execute('''
                CREATE TABLE IF NOT EXISTS unique_events (
                    topic TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    timestamp TEXT NOT NULL, -- Simpan sebagai ISO8601 string
                    source TEXT NOT NULL,
                    payload TEXT NOT NULL, -- Simpan payload JSON sebagai string
                    processed_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (topic, event_id)
                )
            ''')
            # Tabel untuk statistik (hanya 1 baris)
            await db.execute('''
                 CREATE TABLE IF NOT EXISTS stats_summary (
                    id INTEGER PRIMARY KEY CHECK (id = 1), -- Ensure only one row
                    received_count INTEGER DEFAULT 0,
                    unique_processed_count INTEGER DEFAULT 0,
                    duplicate_dropped_count INTEGER DEFAULT 0
                )
            ''')
            # Inisialisasi baris stats jika belum ada
            await db.execute('''
                INSERT OR IGNORE INTO stats_summary (id, received_count, unique_processed_count, duplicate_dropped_count)
                VALUES (1, 0, 0, 0)
            ''')
            await db.commit()
        logging.info(f"Database '{DB_FILE}' initialized successfully.")
    except aiosqlite.Error as e:
        logging.error(f"Failed to initialize database: {e}")
        _db_conn = None # Ensure conn is None if init fails
        raise
    except Exception as e:
         logging.error(f"Unexpected error during storage init: {e}")
         _db_conn = None
         raise


# Singleton pattern sederhana untuk storage
class EventStorage:
    async def is_duplicate(self, topic: str, event_id: str) -> bool:
        """Checks if an event is a duplicate. If not, records it. Updates stats."""
        async with get_db_cursor() as db:
            # Cek dulu apakah sudah ada
            async with db.execute(
                "SELECT 1 FROM processed_ids WHERE topic = ? AND event_id = ?",
                (topic, event_id)
            ) as cursor:
                exists = await cursor.fetchone()

            if exists:
                # Sudah ada, ini duplikat
                logging.info(f"Duplicate detected: topic={topic}, event_id={event_id}")
                # Update statistik duplikat
                await db.execute("UPDATE stats_summary SET duplicate_dropped_count = duplicate_dropped_count + 1 WHERE id = 1")
                await db.commit()
                return True
            else:
                # Belum ada, coba insert
                try:
                    await db.execute(
                        "INSERT INTO processed_ids (topic, event_id) VALUES (?, ?)",
                        (topic, event_id)
                    )
                    await db.commit()
                    return False # Berhasil insert, bukan duplikat
                except aiosqlite.IntegrityError:
                    # Jika ada race condition (jarang terjadi tapi mungkin), anggap duplikat
                    logging.warning(f"Duplicate detected (race condition?): topic={topic}, event_id={event_id}")
                    await db.execute("UPDATE stats_summary SET duplicate_dropped_count = duplicate_dropped_count + 1 WHERE id = 1")
                    await db.commit()
                    return True
                except aiosqlite.Error as e:
                     logging.error(f"DB error checking/inserting duplicate {event_id}: {e}")
                     await db.rollback() # Rollback on error
                     raise # Re-raise after logging

    async def store_unique_event(self, event_dict: Dict[str, Any]):
        """Stores a unique event and updates unique count stats."""
        # Pastikan timestamp adalah string ISO format
        ts_iso = event_dict['timestamp']
        if isinstance(ts_iso, datetime):
            ts_iso = ts_iso.isoformat()

        async with get_db_cursor() as db:
            try:
                # Simpan event unik (asumsi is_duplicate sudah dipanggil sebelumnya dan return False)
                await db.execute(
                    """INSERT INTO unique_events (topic, event_id, timestamp, source, payload)
                       VALUES (?, ?, ?, ?, ?)""",
                    (event_dict['topic'], event_dict['event_id'], ts_iso, event_dict['source'], json.dumps(event_dict['payload']))
                )
                # Update statistik unik
                await db.execute("UPDATE stats_summary SET unique_processed_count = unique_processed_count + 1 WHERE id = 1")
                await db.commit()
                logging.info(f"Stored unique event: topic={event_dict['topic']}, event_id={event_dict['event_id']}")
            except aiosqlite.IntegrityError:
                # Seharusnya tidak terjadi jika is_duplicate dipanggil dulu, tapi sebagai pengaman
                logging.warning(f"Attempted to store duplicate event again: topic={event_dict['topic']}, event_id={event_dict['event_id']}")
            except aiosqlite.Error as e:
                logging.error(f"Failed to store unique event {event_dict['event_id']}: {e}")
                await db.rollback() # Rollback jika ada error lain
            except Exception as e: # Catch non-DB errors too
                 logging.error(f"Unexpected error storing event {event_dict['event_id']}: {e}")
                 await db.rollback()

    async def update_received_count(self, count: int = 1):
        """Increments the received event count in stats."""
        async with get_db_cursor() as db:
            try:
                await db.execute("UPDATE stats_summary SET received_count = received_count + ? WHERE id = 1", (count,))
                await db.commit()
            except aiosqlite.Error as e:
                logging.error(f"Failed to update received count: {e}")
                await db.rollback()

    async def get_unique_events(self, topic: Optional[str] = None) -> List[Dict[str, Any]]:
        """Retrieves unique events, optionally filtered by topic."""
        events = []
        query = "SELECT topic, event_id, timestamp, source, payload FROM unique_events"
        params = []
        if topic:
            query += " WHERE topic = ?"
            params.append(topic)
        query += " ORDER BY processed_at DESC" # Urutkan berdasarkan waktu proses (baru ke lama)

        async with get_db_cursor() as db:
            try:
                async with db.execute(query, params) as cursor:
                    async for row in cursor:
                        try:
                            payload = json.loads(row[4]) # Parse JSON string kembali ke dict
                        except json.JSONDecodeError:
                            logging.warning(f"Could not decode payload for event_id {row[1]}")
                            payload = {"error": "payload decode failed"}
                        events.append({
                            "topic": row[0],
                            "event_id": row[1],
                            "timestamp": row[2], # Return as ISO string
                            "source": row[3],
                            "payload": payload
                        })
            except aiosqlite.Error as e:
                 logging.error(f"Failed to retrieve events: {e}")
        return events

    async def get_stats(self) -> Dict[str, Any]:
        """Retrieves the current stats from the database."""
        stats_data = {"received": 0, "unique_processed": 0, "duplicate_dropped": 0}
        async with get_db_cursor() as db:
            try:
                async with db.execute("SELECT received_count, unique_processed_count, duplicate_dropped_count FROM stats_summary WHERE id = 1") as cursor:
                    row = await cursor.fetchone()
                    if row:
                        stats_data["received"] = row[0]
                        stats_data["unique_processed"] = row[1]
                        stats_data["duplicate_dropped"] = row[2]
            except aiosqlite.Error as e:
                logging.error(f"Failed to retrieve stats: {e}")
                # Return default/zeroed stats on error
        return stats_data

    async def get_distinct_topics(self) -> List[str]:
        """Retrieves a list of distinct topics seen."""
        topics = []
        query = "SELECT DISTINCT topic FROM unique_events ORDER BY topic"
        async with get_db_cursor() as db:
            try:
                async with db.execute(query) as cursor:
                    async for row in cursor:
                        topics.append(row[0])
            except aiosqlite.Error as e:
                logging.error(f"Failed to retrieve distinct topics: {e}")
        return topics

# Global instance (Singleton pattern sederhana)
_event_storage_instance = None

def get_storage() -> EventStorage:
    """Gets the singleton instance of EventStorage."""
    global _event_storage_instance
    if _event_storage_instance is None:
        _event_storage_instance = EventStorage()
    return _event_storage_instance

async def close_storage():
    """Closes the database connection."""
    global _db_conn
    if _db_conn:
        try:
            await _db_conn.close()
            _db_conn = None
            logging.info("Database connection closed.")
        except aiosqlite.Error as e:
            logging.error(f"Error closing database connection: {e}")