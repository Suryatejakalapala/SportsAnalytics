import json
import requests
from confluent_kafka import Producer
from config.config import KAFKA_BOOTSTRAP_SERVERS, API_KEY, API_URL, TOPICS
from transformers.football_transformer import extract_match_score, extract_match_events

def get_live_fixtures():
    headers = {"x-apisports-key": API_KEY}
    response = requests.get(f"{API_URL}/fixtures", headers=headers, params={"live": "all"})
    return response.json().get('response', [])

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed for {msg.key()}: {err}")
    else:
        print(f"Delivered to {msg.topic()} partition {msg.partition()} offset {msg.offset()}")

def create_producer():
    return Producer({
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS
    })

def produce_live_data():
    producer = create_producer()
    fixtures = get_live_fixtures()

    for fixture in fixtures:
        # produce match score
        score = extract_match_score(fixture)
        producer.produce(
            topic=TOPICS['scores'],
            key=str(score['fixture_id']),
            value=json.dumps(score).encode('utf-8'),
            callback=delivery_report
        )

        # produce individual events
        events = extract_match_events(fixture)
        for event in events:
            producer.produce(
                topic=TOPICS['events'],
                key=str(event['fixture_id']),
                value=json.dumps(event).encode('utf-8'),
                callback=delivery_report
            )

    producer.flush()
    print(f"Produced data for {len(fixtures)} fixtures")