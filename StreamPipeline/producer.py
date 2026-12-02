import json
import time
from pathlib import Path

from kafka import KafkaProducer

# One simulated day takes 24*60/SPEEDUP real minutes (120 -> about 12 minutes).
SPEEDUP = 120

# Folder this script is in, so the JSON file is found wherever the script is run from
BASE = Path(__file__).parent


# ---- Send functions: identical to lab9/kafka-producer-game/producer.py
def kafka_python_producer_sync(producer, msg, topic):
    producer.send(topic, bytes(msg, encoding='utf-8'))
    print("Sending " + msg)
    producer.flush(timeout=60)


def success(metadata):
    print(metadata.topic)


def error(exception):
    print(exception)


def kafka_python_producer_async(producer, msg, topic):
    producer.send(topic, bytes(msg, encoding='utf-8')).add_callback(success).add_errback(error)
    producer.flush()


# ---- Read the prepared file and send it: the lab's produce_from_file, plus a pause
def produce_from_file(producer, file):
    print(file)
    f = open(file)
    data = json.load(f)                      # flights_today.json, already sorted by emit_min
    prev = None
    for item in data:
        emit_min = item.pop("emit_min")      # when this flight "happens"; not part of the message
        # Pause for the (sped-up) time between this flight and the previous one,
        # so the day unfolds over ~12 minutes instead of arriving all at once.
        if prev is not None and emit_min > prev:
            time.sleep((emit_min - prev) * 60 / SPEEDUP)
        kafka_python_producer_sync(producer, json.dumps(item), 'flights')
        prev = emit_min
    f.close()


# ---- Start the producer (one feed of departures -> one loop, no threads: threads would mix up the order)
def run_job():
    producer = KafkaProducer(bootstrap_servers='104.197.169.130:9092')  # use your VM's external IP Here!
    # Run prepare_flights.py first: it writes flights_today.json into this same folder.
    produce_from_file(producer, BASE / 'flights_today.json')


if __name__ == '__main__':
    run_job()