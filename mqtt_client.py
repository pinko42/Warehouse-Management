import json
import logging
import ssl
from pathlib import Path
from queue import Queue
from threading import Event

import paho.mqtt.client as mqtt


class MQTTClient:
    """Background MQTT client. Drain messages with messages.get_nowait() per frame."""

    def __init__(self, client_id, topics=None, *, host="127.0.0.1", port=8883,
                 insecure_local=False):
        if insecure_local and host != "127.0.0.1":
            raise ValueError("insecure_local requires 127.0.0.1")

        self._endpoint = (host, port)
        self._topics = [topics] if isinstance(topics, str) else list(topics or [])
        self.messages = Queue()
        self._ready = Event()
        self._client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2, client_id=client_id,
            reconnect_on_failure=True,
        )
        certs = Path(__file__).resolve().parent / "certs"
        self._client.tls_set(
            ca_certs=str(certs / "ca-root.pem"),
            certfile=str(certs / "client-certificate.pem"),
            keyfile=str(certs / "client-private.pem"),
            cert_reqs=ssl.CERT_NONE if insecure_local else ssl.CERT_REQUIRED,
        )
        if insecure_local:
            self._client.tls_insecure_set(True)

        self._client.reconnect_delay_set(min_delay=1, max_delay=30)
        self._client.on_connect = self._on_connect
        self._client.on_subscribe = self._on_subscribe
        self._client.on_disconnect = self._on_disconnect
        self._client.on_message = self._on_message

    def start(self):
        self._client.connect_async(*self._endpoint)
        self._client.loop_start()

    def wait_ready(self, timeout=0):
        """Poll without blocking by default, or wait up to timeout seconds."""
        return self._ready.wait(timeout)

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        self._ready.clear()
        if reason_code.is_failure:
            logging.error("MQTT connection refused: %s", reason_code)
        elif self._topics:
            # One SUBACK covers all configured topics, including after reconnect.
            result, _ = client.subscribe([(topic, 1) for topic in self._topics])
            if result != mqtt.MQTT_ERR_SUCCESS:
                logging.error("MQTT subscribe failed: %s", mqtt.error_string(result))
        else:
            self._ready.set()

    def _on_subscribe(self, client, userdata, mid, reason_codes, properties):
        if any(code.is_failure for code in reason_codes):
            logging.error("MQTT subscription rejected: %s", reason_codes)
            return
        self._ready.set()

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):
        self._ready.clear()

    def _on_message(self, client, userdata, message):
        if not message.payload:  # Empty publications can clear retained records.
            return
        try:
            payload = json.loads(message.payload.decode("utf-8"))
        except (ValueError, RecursionError):
            logging.warning("Ignoring invalid JSON on %s", message.topic)
            return
        self.messages.put((message.topic, payload))

    def set_will(self, topic, payload, *, qos=1, retain=False):
        """Configure the broker's last will before start()."""
        self._client.will_set(topic, json.dumps(payload, allow_nan=False),
                              qos=qos, retain=retain)

    def publish(self, topic, payload, *, qos=1, retain=False):
        if not self._ready.is_set():
            raise ConnectionError("MQTT client is not ready")
        return self._client.publish(topic, json.dumps(payload, allow_nan=False),
                                    qos=qos, retain=retain)

    def clear_retained(self, topic):
        """Remove a retained record with MQTT's zero-length payload."""
        return self._client.publish(topic, b"", qos=1, retain=True)

    def stop(self):
        self._client.disconnect()
        self._client.loop_stop()
        self._ready.clear()
