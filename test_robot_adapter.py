import os
import subprocess
import sys
import unittest
from pathlib import Path
from time import monotonic
from unittest.mock import Mock
from uuid import uuid4

from mqtt_client import MQTTClient
from robot import Robot, RobotState
from robot_adapter import RobotAdapter
from traffic_manager import TrafficManager
from vda5050 import VDA5050
from warehouse import create_warehouse


class AdapterTests(unittest.TestCase):
    def setUp(self):
        self.graph = create_warehouse()
        self.serial = "Test-" + uuid4().hex[:8]
        self.protocol = VDA5050("WarehouseSim", self.serial)
        self.traffic = TrafficManager()
        self.robot = Robot(self.serial, self.graph, "N0_0", 5, self.traffic)
        self.traffic.reserve_node(self.serial, "N0_0")
        self.client = MQTTClient(self.serial, self.protocol.topic("order"), insecure_local=True)
        self.adapter = RobotAdapter(self.robot, self.protocol, self.client, "warehouse")

    def send(self, oid, route=("N0_0", "N0_1", "N0_2")):
        order = self.protocol.order(self.graph, route, oid, "warehouse")
        self.client.messages.put((self.protocol.topic("order"), order))
        return order

    def test_invalid(self):
        self.send("edge")["edges"][0]["edgeId"] = "bad"
        self.send("release")["edges"][0]["released"] = False
        self.send("sequence")["nodes"][1]["sequenceId"] = 4
        self.send("position")["nodes"][1]["nodePosition"]["x"] = 3
        self.send("unknown")["nodes"][1]["nodeId"] = "unknown"
        self.send("start", ["N0_1", "N0_2"])
        del self.send("schema")["edges"]
        self.send("jump")["nodes"][1]["nodeId"] = "N2_0"
        with self.assertLogs(level="WARNING") as logs:
            self.adapter._drain()
        self.assertEqual(len(logs.records), 8)
        self.assertEqual(self.robot.state, RobotState.IDLE)

    def test_reservation_duplicate_busy_and_return(self):
        self.client.wait_ready = Mock(return_value=True)
        self.client.publish = Mock(return_value=Mock(rc=0))
        self.traffic.reserve_node("other", "N0_1")
        loop = ["N0_0", "N0_1", "N0_0"]
        self.send("first", loop)
        self.adapter.update()
        self.robot.update(1)
        self.adapter.update()
        self.assertEqual(self.robot.state, RobotState.WAITING)
        self.assertFalse(self.client.publish.call_args.args[1]["driving"])
        self.assertFalse(self.traffic.reserved_edges)
        del self.traffic.reserved_nodes["N0_1"]
        self.robot.update(0.5)
        self.adapter.update()
        moving = self.client.publish.call_args.args[1]
        self.assertTrue(moving["driving"])
        self.assertEqual(moving["mobileRobotPosition"]["x"], 2.5)
        self.assertEqual(moving["lastNodeSequenceId"], 0)
        self.assertEqual(self.traffic.reserved_edges[frozenset(loop)], self.serial)
        with self.assertLogs(level="WARNING"):
            self.send("first", loop)
            self.send("replacement")
            self.adapter.update()
        self.assertEqual(self.robot.target, "N0_1")
        for _ in range(2):
            self.robot.update(1)
            self.adapter.update()
        self.assertEqual(self.client.publish.call_args.args[1]["lastNodeSequenceId"], 4)
        with self.assertLogs(level="WARNING"):
            self.send("first", loop)
            self.send("replacement")
            self.adapter.update()
        self.assertEqual(self.robot.state, RobotState.COMPLETED)
        self.send("next")
        self.adapter.update()
        self.assertEqual(self.robot.destination, "N0_2")

    def test_external_fleet(self):
        if not os.getenv("SHOW_WAREHOUSE"):
            os.environ["SDL_VIDEODRIVER"] = "dummy"
            os.environ["SDL_AUDIODRIVER"] = "dummy"
        import pygame
        from renderer import Renderer

        view = Renderer(self.graph, [self.robot], self.adapter)
        self.addCleanup(pygame.quit)
        self.client.start()
        self.addCleanup(self.client.stop)
        self.assertTrue(self.client.wait_ready(8))
        self.adapter.update()
        script = Path(__file__).with_name("mqtt_fleet_test.py")
        with subprocess.Popen([sys.executable, str(script), "--serial", self.serial]) as fleet:
            try:
                deadline = monotonic() + 20
                moving_frames = 0
                while fleet.poll() is None and monotonic() < deadline:
                    dt = view.clock.tick(60) / 1000
                    if pygame.event.get(pygame.QUIT):
                        break
                    self.robot.update(dt)
                    self.adapter.update()
                    view.draw()
                    if self.robot.target:
                        moving_frames += 1
                self.assertEqual(fleet.poll(), 0)
                self.assertGreater(moving_frames, 5)
                self.assertEqual(self.robot.state, RobotState.COMPLETED)
                self.assertEqual(self.traffic.reserved_nodes, {"N2_3": self.serial})
                self.assertFalse(self.traffic.reserved_edges)
            finally:
                if fleet.poll() is None:
                    fleet.terminate()
                self.client.clear_retained(self.protocol.topic("connection")).wait_for_publish(2)
