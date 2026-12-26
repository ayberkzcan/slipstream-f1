import time
from confluent_kafka import Producer

TOTAL_MESSAGES = 100_000
SAMPLE_PAYLOAD = (
    '{"driver":"VER","session_time":4125.432,"speed":314,'
    '"rpm":11850,"gear":8,"throttle":100,"brake":false,'
    '"drs":12,"x":1452.4,"y":-320.8,"z":124.1}'
)

delivery_errors = 0
successful_deliveries = 0

def on_delivery(err, _msg):
    global delivery_errors, successful_deliveries
    if err is not None:
        delivery_errors += 1
    else:
        successful_deliveries += 1

producer = Producer({
    "bootstrap.servers": "localhost:19092",
    "acks": "all",
})

start_time = time.perf_counter()

for i in range(TOTAL_MESSAGES):
    producer.produce(
        "f1-telemetry",
        key="VER",
        value=SAMPLE_PAYLOAD,
        callback=on_delivery,
    )
    if i % 1000 == 0:
        producer.poll(0)

remaining = producer.flush(timeout=10)
elapsed = time.perf_counter() - start_time

print(
    f"Elapsed: {elapsed:.2f} s | "
    f"Throughput: {successful_deliveries / elapsed:,.0f} msg/s | "
    f"Delivered: {successful_deliveries:,} | "
    f"Errors: {delivery_errors} | "
    f"Undelivered: {remaining}"
)