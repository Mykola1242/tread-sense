import os

MQTT_BROKER_HOST = os.environ.get("MQTT_BROKER_HOST", "mqtt")
MQTT_BROKER_PORT = 1883
MQTT_TOPIC = "agent_data_topic"
HUB_MQTT_TOPIC = "processed_data_topic"

DB_URL = os.environ.get("DB_URL", "postgresql://postgres:password@db:5432/tread_sense")
DELAY = 0.5