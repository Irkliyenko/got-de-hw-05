from kafka.admin import KafkaAdminClient, NewTopic
from kafka import KafkaConsumer

# Kafka broker address
BOOTSTRAP_SERVERS = "localhost:9092"

# Unique name suffix — change to your own identifier
MY_NAME = "ira"

TOPIC_BUILDING  = f"building_sensors_{MY_NAME}"
TOPIC_TEMP      = f"temperature_alerts_{MY_NAME}"
TOPIC_HUMIDITY  = f"humidity_alerts_{MY_NAME}"

admin_client = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)

# Create topics (ignore error if they already exist)
topics = [
    NewTopic(name=TOPIC_BUILDING,  num_partitions=1, replication_factor=1),
    NewTopic(name=TOPIC_TEMP,      num_partitions=1, replication_factor=1),
    NewTopic(name=TOPIC_HUMIDITY,  num_partitions=1, replication_factor=1),
]

try:
    admin_client.create_topics(new_topics=topics, validate_only=False)
    print("Topics created successfully.")
except Exception as e:
    print(f"Note: {e}")

# Verify — list only our topics
print("\nOur topics:")
[print(topic) for topic in admin_client.list_topics() if MY_NAME in topic]

admin_client.close()
