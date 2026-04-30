import json
from confluent_kafka import Consumer, KafkaError
from config.config import KAFKA_BOOTSTRAP_SERVERS, TOPICS

def create_consumer(group_id='sports-analytics-group'):
    return Consumer({
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': group_id,
        'auto.offset.reset': 'earliest'
    })

def consume_scores():
    consumer = create_consumer()
    consumer.subscribe([TOPICS['scores']])

    print("Consuming match scores...")
    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print(f"End of partition reached")
                else:
                    print(f"Error: {msg.error()}")
                continue

            score = json.loads(msg.value().decode('utf-8'))
            print(f"Match: {score['home_team']} vs {score['away_team']} "
                  f"| Score: {score['home_goals']}-{score['away_goals']} "
                  f"| Minute: {score['minute']} "
                  f"| Partition: {msg.partition()} Offset: {msg.offset()}")

    except KeyboardInterrupt:
        print("Stopping consumer...")
    finally:
        consumer.close()

def consume_events():
    consumer = create_consumer()
    consumer.subscribe([TOPICS['events']])

    print("Consuming match events...")
    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    print(f"End of partition reached")
                else:
                    print(f"Error: {msg.error()}")
                continue

            event = json.loads(msg.value().decode('utf-8'))
            print(f"[{event['event_type']}] Minute {event['minute']} "
                  f"| {event['player']} ({event['team']}) "
                  f"| {event['event_detail']} "
                  f"| Fixture: {event['fixture_id']}")

    except KeyboardInterrupt:
        print("Stopping consumer...")
    finally:
        consumer.close()