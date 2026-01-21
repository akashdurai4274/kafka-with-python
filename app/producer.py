import json
from confluent_kafka import Producer
from uuid import uuid4

producer_config = {'bootstrap.servers':'localhost:9092'}
     
producer = Producer(producer_config)

def delivery_report(err, msg):
    if err:
        print(f"Deliver Failed: {err}")
    else:
        print(dir(msg))
        print(f"Delivered: {msg.value().decode('utf-8')}")       
        print(f"Delivery to topic: {msg.topic()} , partition: {msg.partition()}, offset: {msg.offset()}")       
    
order = {
    "order_id": str(uuid4()),
    "user": "Bala",
    "item": "Chicken",
    "quantity": 4
}

value = json.dumps(order).encode('utf-8')

producer.produce(
    topic="orders",
    value=value,
    callback= delivery_report
    )

# print(dir(order))

producer.flush()