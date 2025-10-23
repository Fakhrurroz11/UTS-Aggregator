import requests
import time
import random
import uuid
from datetime import datetime, timezone

# URL aggregator service di Docker Compose (nama service 'aggregator' port 8080)
AGGREGATOR_URL = "http://aggregator:8080/publish"

def generate_event(topic: str, source: str, event_id: str = None, payload_extra: dict = None) -> dict:
    """Membuat contoh event."""
    if event_id is None:
        event_id = str(uuid.uuid4())
    payload = {"message": f"Event from {source}", "random_val": random.randint(1, 100)}
    if payload_extra:
        payload.update(payload_extra)
    
    return {
        "topic": topic,
        "event_id": event_id,
        "timestamp": datetime.now(timezone.utc).isoformat(), # Gunakan ISO 8601 dengan TZ
        "source": source,
        "payload": payload
    }

def send_events(events):
    """Mengirim batch atau single event ke aggregator."""
    try:
        response = requests.post(AGGREGATOR_URL, json=events, timeout=5)
        response.raise_for_status() # Raise error jika status code bukan 2xx
        print(f"Sent {len(events) if isinstance(events, list) else 1} event(s). Response: {response.status_code} - {response.json()}")
    except requests.exceptions.RequestException as e:
        print(f"Error sending event(s): {e}")
    except Exception as e:
        print(f"An unexpected error occurred: {e}")


if __name__ == "__main__":
    print("Publisher starting... waiting for aggregator.")
    # Beri waktu agar aggregator siap di Docker Compose
    time.sleep(10)
    print("Publisher attempting to send events.")

    # Kirim beberapa event awal
    event1 = generate_event("logs", "publisher-1", event_id="event-A")
    event2 = generate_event("metrics", "publisher-1", event_id="event-B")
    send_events([event1, event2])
    time.sleep(2)

    # Kirim duplikat event A
    event_dup = generate_event("logs", "publisher-1-retry", event_id="event-A", payload_extra={"retry": True})
    send_events(event_dup)
    time.sleep(2)
    
    # Kirim event baru
    event3 = generate_event("logs", "publisher-1", event_id="event-C")
    send_events(event3)
    time.sleep(2)

    print("Publisher finished sending initial batch.")

    # Opsional: Loop untuk mengirim event terus menerus
    # count = 0
    # while True:
    #     topic = random.choice(["logs", "metrics", "alerts"])
    #     source = f"publisher-loop-{random.randint(1,3)}"
    #     # Sesekali kirim duplikat event-C
    #     eid = "event-C" if random.random() < 0.1 else None
    #     event = generate_event(topic, source, event_id=eid, payload_extra={"count": count})
    #     send_events(event)
    #     count += 1
    #     time.sleep(random.uniform(0.5, 3.0)) 
