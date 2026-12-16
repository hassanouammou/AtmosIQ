import json
import os
import paho.mqtt.client as mqtt
from confluent_kafka import Producer

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9094")
TOPIC = "meteo"

producer = Producer({"bootstrap.servers": KAFKA_SERVER, "acks": "all"})
compteur = 0
invalides = 0


def on_connect(client, userdata, flags, reason_code, properties):
    print("Connecte a MQTT, code :", reason_code, flush=True)
    client.subscribe("meteo/#", qos=1)


def on_message(client, userdata, msg):
    global compteur, invalides
    try:
        data = json.loads(msg.payload)
        station = str(data["station_id"])
    except (ValueError, KeyError, TypeError):
        invalides += 1
        print("Message invalide ignore :", msg.payload[:80], flush=True)
        return
    producer.produce(TOPIC, key=station, value=msg.payload)
    producer.poll(0)
    compteur += 1
    if compteur % 1000 == 0:
        print(f"{compteur} messages envoyes a Kafka ({invalides} invalides)", flush=True)


client = mqtt.Client(
    mqtt.CallbackAPIVersion.VERSION2,
    client_id="bridge-meteo",
    clean_session=False,
)
client.on_connect = on_connect
client.on_message = on_message
client.connect(MQTT_HOST, MQTT_PORT)

try:
    client.loop_forever()
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
    print(f"Arret propre : {compteur} messages envoyes.", flush=True)
