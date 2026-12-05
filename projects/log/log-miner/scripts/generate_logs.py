"""Generate a small three-service demonstration traffic stream."""

import json
import random
import time
from datetime import UTC, datetime

from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": "localhost:9092"})
services = ["payment-service", "catalog-service", "checkout-service"]
for index in range(900):
    service = random.choice(services)
    error = 300 <= index < 370 and service == "payment-service"
    message = (
        f"Timeout connecting to 10.0.3.{index % 255} after 30000ms"
        if error
        else f"{'Completed request' if index < 600 else 'Deploy v2 handled request'} id={index}"
    )
    record = {
        "timestamp": datetime.now(UTC).isoformat(),
        "service": service,
        "level": "ERROR" if error else "INFO",
        "message": message,
        "pod": f"{service}-{index % 3}",
    }
    producer.produce("raw-logs", key=record["pod"], value=json.dumps(record))
    producer.poll(0)
    time.sleep(0.02)
producer.flush()
