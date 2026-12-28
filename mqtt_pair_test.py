"""Run with uv run python mqtt_pair_test.py against local TLS Mosquitto."""

from queue import Empty
from uuid import uuid4

from mqtt_client import MQTTClient


def exchange(sender, receiver, topic, payload):
    info = sender.publish(topic, payload)
    info.wait_for_publish(timeout=5)
    if not info.is_published():
        raise TimeoutError(f"No publish acknowledgement for {topic}")

    try:
        received = receiver.messages.get(timeout=5)
    except Empty as exc:
        raise TimeoutError(f"No message received on {topic}") from exc
    if received != (topic, payload):
        raise AssertionError(f"Unexpected message: {received}")
    print(f"Received {topic}: {received[1]}")


def main():
    run = uuid4().hex[:10]
    command = f"warehouse/test/{run}/R01/command"
    status = f"warehouse/test/{run}/R01/status"
    fleet = MQTTClient(f"fleet-{run}", [status], insecure_local=True)
    robot = MQTTClient(f"robot-{run}", [command], insecure_local=True)

    try:
        fleet.start()
        robot.start()
        if not fleet.wait_ready(10) or not robot.wait_ready(10):
            raise TimeoutError("Check local Mosquitto, certificates and subscriptions")

        exchange(fleet, robot, command, {"task": 42, "destination": [3, 5]})
        exchange(robot, fleet, status, {"task": 42, "accepted": True})
    finally:
        robot.stop()
        fleet.stop()
    print("PASS - fleet and robot exchanged JSON and disconnected")


if __name__ == "__main__":
    main()
