"""Local Mosquitto integration test. Set SHOW_WAREHOUSE=1 for a visible run."""

import os
import subprocess
import sys
import unittest
from pathlib import Path
from time import monotonic, process_time
from unittest.mock import patch
from uuid import uuid4

import pygame

from mqtt_client import MQTTClient
from mqtt_fleet_test import demo_targets
from mqtt_simulator import MQTTSimulator
from renderer import Renderer
from robot import RobotState


class SimulatorTests(unittest.TestCase):
    def test_blocked_swap(self):
        sim = MQTTSimulator(2)
        a, b = sim.robots
        a.assign_route([a.current_node, b.current_node])
        b.assign_route([b.current_node, a.current_node])
        with self.assertLogs(level="WARNING") as warnings:
            for _ in range(4):
                for robot in sim.robots:
                    robot.update(1)
                sim.update()
        self.assertEqual(len(warnings.records), 2)
        self.assertTrue(all(r.state == RobotState.WAITING for r in sim.robots))
        self.assertEqual(sim.traffic.reserved_nodes, {"N0_0": "R01", "N0_1": "R02"})
        self.assertFalse(sim.traffic.reserved_edges)
        # Isolate the undirected edge check with both endpoint nodes free.
        sim.traffic.reserved_edges[frozenset(("N1_0", "N1_1"))] = "R01"
        self.assertFalse(sim.traffic.request_move("R02", "N1_1", "N1_0"))

    def test_concurrent_orders(self):
        if not os.getenv("SHOW_WAREHOUSE"):
            self.enterContext(patch.dict(os.environ, SDL_VIDEODRIVER="dummy", SDL_AUDIODRIVER="dummy"))
        prefix = "T" + uuid4().hex[:6]
        sim = MQTTSimulator(20, prefix)
        targets = {prefix + s[1:]: node for s, node in demo_targets().items()}
        channels = {a.protocol.topic(k): (a.protocol, k) for a in sim.adapters
                    for k in ("connection", "order", "state")}
        monitor = MQTTClient("observer-" + prefix, channels, insecure_local=True)
        monitor.start()
        self.addCleanup(monitor.stop)
        self.assertTrue(monitor.wait_ready(10))

        def clear_records():
            for adapter in sim.adapters:
                monitor.clear_retained(adapter.protocol.topic("connection")).wait_for_publish(2)

        self.addCleanup(clear_records)
        sim.start()
        self.addCleanup(sim.stop)
        self.assertTrue(all(a.client.wait_ready() for a in sim.adapters))
        self.assertEqual(len(sim.traffic.reserved_nodes), 20)
        # A single real order must enter only its intended subscription.
        target = sim.adapters[6]
        single = target.protocol.order(sim.graph, [target.robot.current_node], "probe", "warehouse")
        monitor.publish(target.protocol.topic("order"), single, qos=1).wait_for_publish(2)
        deadline = monotonic() + 3
        while target.order is None and monotonic() < deadline:
            sim.update()
            pygame.time.wait(5)
        self.assertEqual(target.order, single)
        self.assertTrue(all(a.order is None for a in sim.adapters if a is not target))
        view = Renderer(sim.graph, sim.robots, sim)
        self.addCleanup(pygame.quit)
        script = Path(__file__).with_name("mqtt_fleet_test.py")
        commands = [f"{s}={node}" for s, node in targets.items()]
        frames = []
        start, cpu = monotonic(), process_time()
        peak = 0
        with subprocess.Popen([sys.executable, str(script), "--orders", *commands],
                              stdout=subprocess.DEVNULL) as sender:
            try:
                while sender.poll() is None and monotonic() - start < 20:
                    dt = view.clock.tick(60) / 1000
                    if pygame.event.get(pygame.QUIT):
                        break
                    for robot in sim.robots:
                        robot.update(dt)
                    sim.update()
                    view.draw()
                    moving = [r for r in sim.robots if r.target]
                    if moving:
                        frames.append(dt)
                    peak = max(peak, len(moving))
                    self.assertEqual(len(sim.traffic.reserved_nodes), 20 + len(moving))
                    self.assertEqual(len(sim.traffic.reserved_edges), len(moving))
                    for r in sim.robots:
                        self.assertEqual(sim.traffic.reserved_nodes[r.current_node], r.robot_id)
                    for r in moving:
                        edge = frozenset((r.current_node, r.target))
                        self.assertEqual(sim.traffic.reserved_edges[edge], r.robot_id)
                        self.assertEqual(sim.traffic.reserved_nodes[r.target], r.robot_id)
                self.assertEqual(sender.poll(), 0)
            finally:
                if sender.poll() is None:
                    sender.terminate()
        self.assertEqual(peak, 20)
        print(f"Moving FPS {len(frames)/sum(frames):.1f}, max frame {max(frames)*1000:.0f}ms, "
              f"CPU {process_time()-cpu:.2f}s in {monotonic()-start:.2f}s")
        self.assertFalse(sim.traffic.reserved_edges)
        self.assertEqual({r.robot_id: r.current_node for r in sim.robots}, targets)
        sim.stop()
        self.assertFalse(any(a.client.wait_ready() for a in sim.adapters))
        online, offline, driving, completed = set(), set(), set(), set()
        orders = {}
        while len(offline) < 20:
            topic, msg = monitor.messages.get(timeout=5)
            protocol, kind = channels[topic]
            protocol.validate(kind, msg)
            serial = protocol.serial_number
            if kind == "connection":
                self.assertIn(msg["connectionState"], ("ONLINE", "OFFLINE"))
                (online if msg["connectionState"] == "ONLINE" else offline).add(serial)
            elif kind == "order":
                orders[serial] = msg["orderId"]
            elif msg["orderId"]:
                self.assertEqual(msg["orderId"], orders[serial])
                if msg["driving"]:
                    driving.add(serial)
                if not msg["nodeStates"] and msg["lastNodeId"] == targets[serial]:
                    completed.add(serial)
        for seen in (online, offline, driving, completed):
            self.assertEqual(seen, set(targets))
        self.assertEqual(len(set(orders.values())), 20)
        for adapter in sim.adapters:
            expected = {orders[adapter.robot.robot_id]}
            if adapter is target:
                expected.add("probe")
            self.assertEqual(adapter._seen, expected)
