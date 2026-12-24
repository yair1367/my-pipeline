import random
from producer import main as prod_main
import time
while True:
    user_id = f"s-{random.randint(1,100)}"
    amount = random.randint(1,1000)
    tx_id = str(uuid.uuid4())

    time.sleep(random.randint(3,6))