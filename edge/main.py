import json
import requests
from paho.mqtt import client as mqtt_client
import config
from edge.data_processing import process_agent_data
from app.entities.agent_data import AgentData

def on_message(client, userdata, msg):
    try:
        data = AgentData(**json.loads(msg.payload))
        processed = process_agent_data(data)
        # Надсилаємо напряму в Store API
        requests.post(f"{config.HUB_URL}/processed_agent_data/", 
                      data=processed.model_dump_json())
    except Exception as e:
        print(f"Edge error: {e}")

def run():
    client = mqtt_client.Client()
    client.on_message = on_message
    client.connect(config.MQTT_BROKER_HOST, config.MQTT_BROKER_PORT)
    client.subscribe(config.MQTT_TOPIC)
    client.loop_forever()

if __name__ == "__main__":
    run()