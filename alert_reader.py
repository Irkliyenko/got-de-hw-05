import json
from kafka import KafkaConsumer

# Kafka broker address
BOOTSTRAP_SERVERS = "localhost:9092"

# Must match the name used in create_topics.py
MY_NAME = "ira"
TOPIC_TEMP     = f"temperature_alerts_{MY_NAME}"
TOPIC_HUMIDITY = f"humidity_alerts_{MY_NAME}"

consumer = KafkaConsumer(
    TOPIC_TEMP,
    TOPIC_HUMIDITY,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="alert_reader",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

print(f"Listening to alert topics: '{TOPIC_TEMP}', '{TOPIC_HUMIDITY}'")
print("=" * 60)

try:
    for message in consumer:
        alert = message.value
        topic = message.topic

        tag = "🌡️  TEMPERATURE" if topic == TOPIC_TEMP else "💧 HUMIDITY"

        print(f"\n{tag} ALERT")
        print(f"  Sensor ID   : {alert['sensor_id']}")
        print(f"  Timestamp   : {alert['timestamp']}")
        print(f"  Temperature : {alert['temperature']}°C")
        print(f"  Humidity    : {alert['humidity']}%")
        print(f"  Message     : {alert['message']}")
        print("-" * 60)

except KeyboardInterrupt:
    print("\nAlert reader stopped.")
finally:
    consumer.close()
