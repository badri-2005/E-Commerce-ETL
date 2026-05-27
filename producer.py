import json
import random
import time
from datetime import datetime
# To generating random unique id
import uuid
# In Kafka data is processed as Bits

# Kafka Producer
from kafka import KafkaProducer


BOOTSTRAP_SERVERS = "localhost:29092"
topic_NAME = "raw_events"

# Creating instance for kafkaProducer
Producer = KafkaProducer(
    bootstrap_servers = BOOTSTRAP_SERVERS,
    # Data need to send as key value pairs
    key_serializer = lambda k : k.encode("utf-8") if k else None,
    # value -  encoded and stored in json file
    value_serializer = lambda v : json.dumps(v).encode("utf-8")
)

EVENT_TYPES = ["PAGE_VIEW","ADD_TO_CART","PURCHASE"]
INVALID_EVENTS_TYPES = ["CLICK","VIEW","PAY"]

def generate_event():
    # Only is_valid will be true for 25%
    is_invalid = random.random() < 0.25
    
    # Generate Random User Id
    customer_id = f"CUST_{random.randint(1,5)}"
    
    # Generate ramdom events from the predefined Event_Types
    event_type = random.choice(EVENT_TYPES)
    
    # Random amount generation
    amount = round(random.uniform(10,500),2)
    
    currency = "USD"
    
    invalid_field = None
    if is_invalid:
        invalid_field = random.choice([
            "customer_id",
            "event_type",
            "amount",
            "currency"
        ])
        
    event = {
        "event_id" : str(uuid.uuid4()),
        "customer_id" : None if invalid_field == "customer_id" else customer_id,
        "event_type" : (
            random.choice(INVALID_EVENTS_TYPES)
            if invalid_field == "event_type"
            else event_type
        ),
        "amount" : (
            random.uniform(-500,-10)
            if invalid_field == "amount"
            else amount
        ),
        "currency" : None if invalid_field == "currency" else currency,
        # To store the present time in the field
        "event_timestamp" : datetime.utcnow().isoformat(),
        
        "is_valid" : not is_invalid,
        
        "invalid_field" : invalid_field
    }
    
    return event["customer_id"] , event

print("Starting Kafka Producer.....")

while True:
    key , event = generate_event()
    
    Producer.send(
        topic = topic_NAME,
        key = key,
        value = event
    )
    
    print(f"Produced Event | key={key} | valid={event['is_valid']}")
    
    # Once a event is executed it wait for 1 second and then it continuex
    time.sleep(1)
    
    