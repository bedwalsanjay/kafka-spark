import json
import time
import random
from kafka import KafkaProducer
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='kafka:29092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

products = ['P001', 'P002', 'P003', 'P004', 'P005']
prices   = {'P001': 29.99, 'P002': 49.99, 'P003': 9.99, 'P004': 99.99, 'P005': 19.99}

order_id = 1
print("Producer started. Sending order events to topic: orders")

while True:
    event = {
        "order_id":   order_id,
        "user_id":    f"U{random.randint(100, 999)}",
        "product_id": random.choice(products),
        "price":      prices[random.choice(products)],
        "timestamp":  datetime.utcnow().isoformat()
    }
    producer.send('orders', value=event)
    print(f"Sent: {event}")
    order_id += 1
    time.sleep(2)