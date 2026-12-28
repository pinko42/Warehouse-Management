import ssl
import paho.mqtt.client as mqtt


def on_connect(client, userdata, flags, reason, properties):
    print("Connection result:", reason)
    if reason.is_failure:
        return

    client.subscribe("warehouse/test")


def on_message(client, userdata, message):
    print("Topic:", message.topic)
    print("Message:", message.payload.decode())


def on_subscribe(client, userdata, mid, reason_codes, properties):
    client.publish("warehouse/test", "Hello Warehouse!")


client = mqtt.Client(
    mqtt.CallbackAPIVersion.VERSION2,
    client_id="warehouse-test"
)

client.tls_set(
    ca_certs="certs/ca-root.pem",
    certfile="certs/client-certificate.pem",
    keyfile="certs/client-private.pem",
    cert_reqs=ssl.CERT_NONE
)

client.tls_insecure_set(True)

client.on_connect = on_connect
client.on_message = on_message
client.on_subscribe = on_subscribe

client.connect("127.0.0.1", 8883)
client.loop_forever()