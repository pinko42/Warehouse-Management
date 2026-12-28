"""Broker-backed service test and deterministic dispatcher tests."""

import socket
import tempfile
import subprocess
import sys
import unittest
from pathlib import Path
from time import monotonic, sleep
from unittest.mock import Mock
from uuid import uuid4

from fleet_service import ACK_TIMEOUT, STALE, FleetService
from mqtt_client import MQTTClient
from vda5050 import VDA5050


class DispatchTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.client.publish.return_value.rc = 0
        self.fleet = FleetService(self.client, expected=2)
        self.now = monotonic()
        self.a = VDA5050("WarehouseSim", "R01")
        self.b = VDA5050("WarehouseSim", "R02")
        for p, node in [(self.a, "N0_0"), (self.b, "N0_3")]:
            self.connection(p, "ONLINE")
            self.feedback(p, node)

    def connection(self, protocol, status):
        self.fleet.receive(protocol.topic("connection"), protocol.connection(status), self.now)

    def feedback(self, protocol, node, order=None, index=0):
        x, y = self.fleet.graph.nodes[node]["pos"]
        sleep(0.003)  # Distinct millisecond timestamps for synthetic reports.
        state = protocol.state(order, node_index=index, idle_node=node,
                               position=dict(x=x, y=y, theta=0, localized=True, mapId="warehouse"))
        self.fleet.receive(protocol.topic("state"), state, self.now)
        return state

    def test_lifecycle_and_ack_lock(self):
        task = self.fleet.enqueue("N0_1")
        self.assertEqual(task.status, "pending")
        self.fleet.dispatch(self.now)
        self.assertEqual((task.serial, task.status), ("R01", "assigned"))
        order = self.client.publish.call_args.args[1]
        self.connection(self.b, "OFFLINE")
        self.fleet.enqueue("N1_0")
        self.fleet.dispatch(self.now)
        self.assertEqual(self.client.publish.call_count, 1)
        old = self.feedback(self.a, "N0_0", order)
        self.assertEqual(task.status, "in progress")
        self.feedback(self.a, "N0_1", order, 1)
        self.fleet.receive(self.a.topic("state"), old, self.now)
        self.assertEqual(task.status, "completed")
        self.assertEqual(self.fleet.robots["R01"].state["lastNodeId"], "N0_1")
        self.fleet.dispatch(self.now)
        self.assertEqual(self.client.publish.call_count, 2)

    def test_weighted_and_blocked(self):
        self.fleet.graph["N0_0"]["N0_1"]["weight"] = 100
        blocked = self.fleet.enqueue("N0_0")
        task = self.fleet.enqueue("N0_1")
        self.fleet.dispatch(self.now)
        self.assertEqual(blocked.status, "pending")
        self.assertEqual(task.serial, "R02")
        crossing = self.fleet.enqueue("N0_2")
        self.fleet.dispatch(self.now)
        self.assertEqual(crossing.status, "pending")
        self.assertEqual(self.client.publish.call_count, 1)
        order = self.client.publish.call_args.args[1]
        self.feedback(self.b, "N0_1", order, 2)
        self.fleet.dispatch(self.now)
        self.assertEqual(crossing.status, "assigned")
        self.assertEqual(blocked.status, "pending")

    def test_stale_reconnect_and_timeout(self):
        self.connection(self.a, "CONNECTION_BROKEN")
        self.now += STALE + 1
        task = self.fleet.enqueue("N1_0")
        self.fleet.dispatch(self.now)
        self.assertEqual(task.status, "pending")
        self.connection(self.a, "ONLINE")
        self.fleet.dispatch(self.now)
        self.assertEqual(task.status, "pending")
        self.feedback(self.a, "N0_0")
        self.fleet.dispatch(self.now)
        self.assertEqual(task.status, "assigned")
        self.now += ACK_TIMEOUT + 1
        with self.assertLogs(level="WARNING"):
            self.fleet.dispatch(self.now)
        self.assertEqual(task.status, "failed")
        self.feedback(self.a, "N0_0")
        self.fleet.enqueue("N2_0")
        self.fleet.dispatch(self.now)
        self.assertEqual(self.client.publish.call_count, 1)
        self.assertIn("N1_0", self.fleet.reservations())


class BrokerBatch(unittest.TestCase):
    def test_batch(self):
        output = self.simulate(20, ["--tasks", "40"])
        self.assertIn("online=20/20 fresh=20", output)
        self.assertIn("completed=40 failed=0", output)

    def test_reconnect_during_mission(self):
        output = self.simulate(1, ["--target", "N0_3", "--target", "N0_4"], disconnect=True)
        self.assertIn("CONNECTION_BROKEN", output)
        self.assertIn("online=1/1 fresh=1", output)
        self.assertIn("completed=2 failed=0", output)

    def test_baseline_batch(self):
        output = self.simulate(20, ["--mode", "baseline", "--tasks", "40"])
        self.assertIn("completed=40 failed=0", output)

    def test_swap(self):
        self.directed(["N0_0", "N0_1"], ["N0_1", "N0_0"])

    def test_ring(self):
        starts = ["N1_1", "N1_2", "N2_2", "N2_1"]
        self.directed(starts, starts[1:] + starts[:1])

    def test_intersection(self):
        self.directed(["N2_0", "N0_2"], ["N2_4", "N4_2"], cycle=False)

    def directed(self, starts, goals, cycle=True):
        output = self.simulate(len(starts), [], starts=starts, goals=goals)
        self.assertIn(f"completed={len(starts)} failed=0", output)
        if cycle:
            self.assertIn("Wait cycle:", output)
            self.assertRegex(output, r"parking=[1-9]")

    def simulate(self, count, options, disconnect=False, starts=None, goals=None):
        from mqtt_simulator import MQTTSimulator
        prefix = "Batch" + uuid4().hex[:6]
        sim = MQTTSimulator(count, prefix)
        if starts:
            # Place test robots before any connection or motion.
            sim.traffic.reserved_nodes.clear()
            for robot, node, goal in zip(sim.robots, starts, goals, strict=True):
                robot.current_node = node
                robot.position = sim.graph.nodes[node]["pos"]
                sim.traffic.reserve_node(robot.robot_id, node)
                options.extend(["--mission", f"{robot.robot_id}={goal}"])
        cleaner = MQTTClient("cleanup-" + prefix, insecure_local=True)
        cleaner.start()
        self.addCleanup(cleaner.stop)
        self.assertTrue(cleaner.wait_ready(5))

        def clear_connections():
            for adapter in sim.adapters:
                cleaner.clear_retained(adapter.protocol.topic("connection")).wait_for_publish(2)

        self.addCleanup(clear_connections)
        sim.start()
        self.addCleanup(sim.stop)
        script = Path(__file__).with_name("fleet_service.py")
        cmd = [sys.executable, str(script), "--prefix", prefix, "--expect", str(count),
               "--timeout", "45", *options]
        log = self.enterContext(tempfile.TemporaryFile(mode="w+t"))
        with subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT,
                              text=True) as service:
            try:
                last = monotonic()
                deadline = last + 50
                while service.poll() is None:
                    now = monotonic()
                    self.assertLess(now, deadline)
                    for robot in sim.robots:
                        robot.update(now - last)
                    last = now
                    sim.update()
                    moving = [r for r in sim.robots if r.target]
                    self.assertEqual(len(sim.traffic.reserved_nodes), count + len(moving))
                    self.assertEqual(len(sim.traffic.reserved_edges), len(moving))
                    for r in moving:
                        self.assertEqual(sim.traffic.reserved_nodes[r.target], r.robot_id)
                        edge = frozenset((r.current_node, r.target))
                        self.assertEqual(sim.traffic.reserved_edges[edge], r.robot_id)
                    if disconnect and sim.robots[0].target:
                        sim.adapters[0].client._client.socket().shutdown(socket.SHUT_RDWR)
                        disconnect = False
                    sleep(1/60)
                log.seek(0)
                output = log.read()
                print(output)
                self.assertEqual(service.returncode, 0, output)
                self.assertFalse(sim.traffic.reserved_edges)
                self.assertEqual(len(sim.traffic.reserved_nodes), count)
                if goals:
                    self.assertEqual([r.current_node for r in sim.robots], goals)
                expected = len(goals) if goals else (2 if count == 1 else 40)
                self.assertEqual(sum(len(a._seen) for a in sim.adapters), expected)
                return output
            finally:
                if service.poll() is None:
                    service.terminate()
