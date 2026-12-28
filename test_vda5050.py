"""Run with uv run python -m unittest -v test_vda5050."""

import unittest
from uuid import uuid4

import networkx as nx
from jsonschema import ValidationError

from mqtt_client import MQTTClient
from vda5050 import VDA5050
from warehouse import create_warehouse


class ProtocolTests(unittest.TestCase):
    def setUp(self):
        self.vda = VDA5050("WarehouseSim", "R01")
        self.graph = create_warehouse()
        self.route = nx.shortest_path(self.graph, "N0_0", "N0_2")

    def test_route_and_headers(self):
        v = self.vda
        self.assertEqual(v.topic("order"), "vda5050/v3/WarehouseSim/R01/order")
        order = v.order(self.graph, self.route, "A", "floor")
        self.assertEqual(order["version"], "3.0.1")
        self.assertRegex(order["timestamp"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")
        self.assertEqual([n["sequenceId"] for n in order["nodes"]], [0, 2, 4])
        self.assertEqual([e["sequenceId"] for e in order["edges"]], [1, 3])
        self.assertTrue(all(x["released"] for x in order["nodes"] + order["edges"]))
        self.assertEqual(order["nodes"][1]["nodePosition"], {"x": 5, "y": 0, "mapId": "floor"})
        moving = v.state(order, node_index=1, driving=True)
        self.assertEqual(moving["lastNodeSequenceId"], 2)
        self.assertEqual([e["sequenceId"] for e in moving["edgeStates"]], [3])
        done = v.state(order, node_index=2)
        self.assertEqual(done["nodeStates"], [])
        self.assertEqual(done["edgeStates"], [])
        self.assertEqual([order["headerId"], moving["headerId"], done["headerId"]], [0, 0, 1])

    def test_rejections(self):
        v = self.vda
        for route in ([], ["N0_0", "N0_2"]):
            with self.assertRaises(ValueError):
                v.order(self.graph, route, "A", "floor")
        with self.assertRaises(ValidationError):
            v.connection("INVALID")
        order = v.order(self.graph, self.route, "A", "floor")
        with self.assertRaises(ValidationError):
            v.state(order, charge=110)
        with self.assertRaises(ValueError):
            v.validate("order", dict(order, version="3.0.0"))
        del order["nodes"][0]["actions"]
        with self.assertRaises(ValidationError):
            v.validate("order", order)


class LocalBrokerTest(unittest.TestCase):
    def test_exchange(self):
        serial = "Sim-" + uuid4().hex[:10]
        fleet = VDA5050("WarehouseTest", serial)
        robot = VDA5050("WarehouseTest", serial)
        manager = MQTTClient("fc-" + serial, [fleet.topic("state"), fleet.topic("connection")],
                             insecure_local=True)
        vehicle = MQTTClient("agv-" + serial, robot.topic("order"), insecure_local=True)
        vehicle.set_will(robot.topic("connection"), robot.connection("CONNECTION_BROKEN"),
                         retain=True)

        def exchange(sender, tx, receiver, rx, kind, message):
            info = sender.publish(tx, kind, message)
            info.wait_for_publish(timeout=5)
            self.assertTrue(info.is_published())
            topic, incoming = rx.messages.get(timeout=5)
            self.assertEqual(topic, receiver.topic(kind))
            receiver.validate(kind, incoming)
            self.assertEqual(incoming, message)
            return incoming

        manager.start()
        self.addCleanup(manager.stop)
        def remove_test_record():
            info = manager.clear_retained(fleet.topic("connection"))
            info.wait_for_publish(timeout=5)
            self.assertTrue(info.is_published())

        self.addCleanup(remove_test_record)
        vehicle.start()
        self.addCleanup(vehicle.stop)
        self.assertTrue(manager.wait_ready(10) and vehicle.wait_ready(10))

        exchange(robot, vehicle, fleet, manager, "connection", robot.connection("ONLINE"))
        graph = create_warehouse()
        route = nx.shortest_path(graph, "N0_0", "N1_2")
        order = fleet.order(graph, route, "task-42", "warehouse")
        received = exchange(fleet, manager, robot, vehicle, "order", order)
        state = exchange(robot, vehicle, fleet, manager, "state", robot.state(received, driving=True))
        self.assertEqual(state["orderId"], order["orderId"])
        self.assertEqual([n["nodeId"] for n in state["nodeStates"]], route[1:])
        exchange(robot, vehicle, fleet, manager, "connection", robot.connection("OFFLINE"))


if __name__ == "__main__":
    unittest.main()
