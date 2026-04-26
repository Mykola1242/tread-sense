import time
from paho.mqtt import client as mqtt_client
import config
from agent.file_datasource import FileDatasource

def run():
    client = mqtt_client.Client()
    while True:
        try:
            client.connect(config.MQTT_BROKER_HOST, config.MQTT_BROKER_PORT)
            break
        except:
            time.sleep(2)
            
    ds = FileDatasource(
        env_path="agent/src/data/environmental.csv",
        parking_path="agent/src/data/parking.csv",
        traffic_path="agent/src/data/traffic_light.csv"
    )
    ds.startReading()
    client.loop_start()
    
    while True:
        for data in ds.read():
            client.publish(config.MQTT_TOPIC, data.model_dump_json())
        time.sleep(config.DELAY)

if __name__ == "__main__":
    run()