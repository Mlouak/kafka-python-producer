from kafka import KafkaProducer
import json
import time
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode()
)

while True:

    data = {

        "tenant_id": "TENANT_001",

        "device_id": "DEV_014",

        "station_id": "1",
        "product_id": "1",

        "timestamp": datetime.utcnow().isoformat(),

        "signal_type": "production",

        "device_status": "online"
    }

    producer.send("signals", data)

    print("sent")

    time.sleep(3)