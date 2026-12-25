import random
import producer
import uuid
import time
while True:
    user_id = f"s-{random.randint(1,100)}"
    amount = random.randint(1,1000)
    tx_id = str(uuid.uuid4())
    event = [{"user_id":user_id, "amount":amount, "tx_id":tx_id }]
    producer.main(event)
    time.sleep(random.randint(3,6))