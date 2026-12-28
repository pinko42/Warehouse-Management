"""Send explicit missions to one or more robots. Start mqtt_simulator.py first."""

import argparse
from queue import Empty
from time import monotonic
from uuid import uuid4

import networkx as nx

from mqtt_client import MQTTClient
from vda5050 import VDA5050
from warehouse import create_warehouse


def demo_targets():
    """Fixed two-step moves for the simulator's initial 20-robot layout."""
    return {f"R{i+1:02d}": f"N{2 + 3 * (i // 10)}_{i % 10}" for i in range(20)}


def send_orders(targets):
    graph = create_warehouse()
    protocols = {s: VDA5050("WarehouseSim", s) for s in targets}
    topics = {v.topic(k): (s, k) for s, v in protocols.items() for k in ("state", "connection")}
    client = MQTTClient("fleet-" + uuid4().hex[:10], topics, insecure_local=True)
    orders = {}
    pending = set(targets)
    client.start()
    try:
        if not client.wait_ready(10):
            raise TimeoutError("Local broker unavailable")
        deadline = monotonic() + 10
        sent = False
        while pending and monotonic() < deadline:
            try:
                topic, message = client.messages.get(timeout=1)
            except Empty:
                continue
            serial, kind = topics[topic]
            protocol = protocols[serial]
            protocol.validate(kind, message)
            if kind == "connection":
                print(serial, message["connectionState"])
                continue
            last = message["lastNodeId"]
            destination = targets[serial]
            if not sent:
                if message["driving"] or message["nodeStates"] or message["edgeStates"]:
                    raise RuntimeError(f"{serial} busy")
                if destination == last or destination not in graph:
                    raise ValueError(f"{serial}: choose a warehouse node different from {last}")
                # Search from the destination on the undirected grid so the
                # default R01 route leaves the occupied starting row first.
                _, path = nx.single_source_dijkstra(graph, destination, last, weight="weight")
                route = path[::-1]
                orders[serial] = protocol.order(graph, route, uuid4().hex, "warehouse")
                if len(orders) == len(targets):
                    for robot_id, order in orders.items():
                        print("Sending", robot_id, order["orderId"], targets[robot_id])
                        protocols[robot_id].publish(client, "order", order).wait_for_publish(3)
                    deadline = monotonic() + 30
                    sent = True
                continue
            order = orders[serial]
            if serial not in pending or message["orderId"] != order["orderId"]:
                continue
            pos = message["mobileRobotPosition"]
            remaining = len(message["nodeStates"])
            print(f"{serial} {last} ({pos['x']:.2f}, {pos['y']:.2f}) "
                  f"driving={message['driving']} remaining={remaining}")
            if not remaining and not message["edgeStates"] and not message["driving"]:
                if (last != destination or (pos["x"], pos["y"]) != graph.nodes[destination]["pos"]
                        or message["lastNodeSequenceId"] != order["nodes"][-1]["sequenceId"]):
                    raise RuntimeError(f"{serial}: unexpected final state")
                print("Completed", serial, order["orderId"])
                pending.remove(serial)
        if pending:
            stalled = pending if sent else pending.difference(orders)
            raise TimeoutError(f"Missing feedback or completion: {sorted(stalled)}")
    finally:
        client.stop()


def run(destination, serial="R01"):
    send_orders({serial: destination})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("destination", nargs="?")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--serial", default="R01")
    mode.add_argument("--orders", nargs="+", metavar="ID=NODE")
    mode.add_argument("--demo", action="store_true", help="Move all 20 from initial positions")
    args = parser.parse_args()
    if args.destination and (args.orders or args.demo):
        parser.error("Use a positional destination only with a single robot")
    if args.demo:
        send_orders(demo_targets())
    elif args.orders:
        targets = {}
        for pair in args.orders:
            serial, sep, node = pair.partition("=")
            if not sep or not serial or not node or serial in targets:
                parser.error("Use unique ID=NODE pairs")
            targets[serial] = node
        send_orders(targets)
    else:
        run(args.destination or "N2_3", args.serial)

