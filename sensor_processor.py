import json
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer

# Kafka broker address
BOOTSTRAP_SERVERS = "localhost:9092"

# Must match the name used in create_topics.py
MY_NAME = "ira"
TOPIC_BUILDING  = f"building_sensors_{MY_NAME}"
TOPIC_TEMP      = f"temperature_alerts_{MY_NAME}"
TOPIC_HUMIDITY  = f"humidity_alerts_{MY_NAME}"

# Alert thresholds
TEMP_THRESHOLD     = 40     # °C
HUMIDITY_HIGH      = 80     # %
HUMIDITY_LOW       = 20     # %

consumer = KafkaConsumer(
    TOPIC_BUILDING,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="sensor_processor",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

print(f"Listening to '{TOPIC_BUILDING}'...")
print("-" * 50)

try:
    for message in consumer:
        data = message.value
        sensor_id   = data["sensor_id"]
        temperature = data["temperature"]
        humidity    = data["humidity"]
        timestamp   = data["timestamp"]

        print(f"[{timestamp}] Sensor {sensor_id} → "
              f"temp={temperature}°C, humidity={humidity}%")

        # ── Temperature alert ──────────────────────────────────────────
        if temperature > TEMP_THRESHOLD:
            alert = {
                "sensor_id":   sensor_id,
                "timestamp":   timestamp,
                "temperature": temperature,
                "humidity":    humidity,
                "message":     f"High temperature alert! {temperature}°C exceeds {TEMP_THRESHOLD}°C threshold.",
            }
            producer.send(TOPIC_TEMP, value=alert)
            producer.flush()
            print(f"  ⚠️  TEMP ALERT sent → {TOPIC_TEMP}")

        # ── Humidity alert ─────────────────────────────────────────────
        if humidity > HUMIDITY_HIGH or humidity < HUMIDITY_LOW:
            reason = (
                f"humidity {humidity}% exceeds {HUMIDITY_HIGH}% threshold."
                if humidity > HUMIDITY_HIGH
                else f"humidity {humidity}% is below {HUMIDITY_LOW}% threshold."
            )
            alert = {
                "sensor_id":   sensor_id,
                "timestamp":   timestamp,
                "temperature": temperature,
                "humidity":    humidity,
                "message":     f"Humidity alert! {reason}",
            }
            producer.send(TOPIC_HUMIDITY, value=alert)
            producer.flush()
            print(f"  💧 HUMIDITY ALERT sent → {TOPIC_HUMIDITY}")

except KeyboardInterrupt:
    print("\nProcessor stopped.")
finally:
    consumer.close()
    producer.close()
