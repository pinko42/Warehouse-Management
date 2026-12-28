"""Energy checks plus a separate-process local Mosquitto charging run."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from queue import Queue
from time import monotonic, sleep
from unittest.mock import Mock
from uuid import uuid4

from battery import Energy
from fleet_service import FleetService
from mqtt_client import MQTTClient
from robot import Robot
from robot_adapter import RobotAdapter
from traffic_manager import TrafficManager
from vda5050 import VDA5050
from warehouse import create_warehouse


class BatteryTests(unittest.TestCase):
    def setUp(self):
        self.graph = create_warehouse()
        self.model = Energy(capacity_wh=50, move_wh_per_m=1, idle_wh_per_s=0.1,
                            low_pct=20, resume_pct=80, charge_wh_per_s=10)
        traffic = TrafficManager()
        self.robot = Robot("R01", self.graph, "N1_0", 5, traffic, energy=self.model, initial_pct=30)
        traffic.reserve_node("R01", "N1_0")
        self.protocol = VDA5050("WarehouseSim", "R01")
        self.client = Mock()
        self.client.messages = Queue()
        self.client.publish.return_value.rc = 0
        self.adapter = RobotAdapter(self.robot, self.protocol, self.client, "warehouse")

    def test_consumption_and_refusal(self):
        self.robot.update(5)
        self.assertAlmostEqual(self.robot.battery.percent, 29)
        # Travel is affordable, but returning to a charger would not be.
        route = ["N1_0", "N1_1", "N1_2"]
        with self.assertRaises(ValueError):
            self.adapter._accept(self.protocol.order(self.graph, route, "long", "warehouse"))
        self.robot.assign_route(route[:2])
        self.robot.update(0.5)
        self.assertAlmostEqual(self.robot.battery.percent, 24)
        self.robot.update(0.5)
        self.assertAlmostEqual(self.robot.battery.percent, 19)
        self.robot.battery.wh = 1
        self.robot.assign_route(["N1_1", "N1_2"])
        self.robot.update(1)
        self.assertIsNone(self.robot.target)
        self.assertFalse(self.robot.traffic.reserved_edges)

    def test_charge_order(self):
        self.robot.battery.wh = 8
        route = ["N1_0", "DockL1"]
        order = self.protocol.order(self.graph, route, "dock", "warehouse", charge_id="start")
        self.adapter._accept(order)
        self.adapter.update()
        state = self.client.publish.call_args.args[1]
        self.assertEqual(state["actionStates"][0]["actionStatus"], "WAITING")
        self.robot.update(1)
        self.adapter.update()
        state = self.client.publish.call_args.args[1]
        self.assertEqual(state["actionStates"][0]["actionStatus"], "FINISHED")
        self.assertTrue(state["powerSupply"]["charging"])
        self.assertEqual(state["powerSupply"]["stateOfCharge"], 10)
        with self.assertRaises(ValueError):
            self.adapter._accept(self.protocol.order(self.graph, route[::-1], "early", "warehouse"))
        self.robot.update(5)
        self.adapter.update()
        self.assertFalse(self.robot.battery.charging)
        self.assertEqual(self.robot.battery.percent, 80)
        self.adapter._accept(self.protocol.order(self.graph, route[::-1], "back", "warehouse"))

    def test_unavailable(self):
        fleet = FleetService(self.client, 1, mode="rolling", energy=self.model)
        now = monotonic()
        for i, node in enumerate(["N1_0", *sorted(fleet.stations)]):
            p = VDA5050("WarehouseSim", f"R{i}")
            fleet.receive(p.topic("connection"), p.connection("ONLINE"), now)
            x, y = fleet.graph.nodes[node]["pos"]
            state = p.state(None, idle_node=node, charge=15, charging=i > 0,
                            position=dict(x=x, y=y, theta=0, localized=True, mapId="warehouse"))
            fleet.receive(p.topic("state"), state, now)
        task = fleet.enqueue("N1_1")
        fleet.dispatch(now)
        self.client.publish.assert_not_called()
        self.assertEqual(task.status, "pending")


class ChargingRun(unittest.TestCase):
    def test_concurrent(self):
        output, peak = self.charging_run(36)
        self.assertEqual(peak, 4)
        self.assertIn("completed=36 failed=0", output)
        self.assertIn("charges=6", output)

    def test_faulty_dock(self):
        output, peak = self.charging_run(20, low=(0, 1, 11), faulty=["DockL1"])
        self.assertLessEqual(peak, 3)
        self.assertIn("could not charge at DockL1, closing station", output)
        self.assertIn("completed=20 failed=0", output)

    def charging_run(self, tasks, low=(0, 9, 10, 19, 1, 11), **options):
        from mqtt_simulator import MQTTSimulator
        prefix = "Energy" + uuid4().hex[:6]
        sim = MQTTSimulator(20, prefix, **options)
        low = [sim.robots[i] for i in low]
        for i, r in enumerate(low):
            r.battery.wh = 15 + i
        cleaner = MQTTClient("cleanup-" + prefix, insecure_local=True)
        cleaner.start()
        self.addCleanup(cleaner.stop)
        self.assertTrue(cleaner.wait_ready(5))

        def clean():
            for a in sim.adapters:
                cleaner.clear_retained(a.protocol.topic("connection")).wait_for_publish(2)

        self.addCleanup(clean)
        sim.start()
        self.addCleanup(sim.stop)
        script = Path(__file__).with_name("fleet_service.py")
        cmd = [sys.executable, str(script), "--prefix", prefix, "--tasks", str(tasks),
               "--interval", "0.55", "--timeout", "70"]
        log = self.enterContext(tempfile.TemporaryFile(mode="w+t"))
        peak = 0
        seen = set()
        with subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT) as process:
            try:
                start = last = monotonic()
                while process.poll() is None:
                    now = monotonic()
                    self.assertLess(now - start, 75)
                    for r in sim.robots:
                        r.update(now - last)
                    last = now
                    sim.update()
                    charging = [r for r in sim.robots if r.battery.charging]
                    peak = max(peak, len(charging))
                    self.assertEqual(len(charging), len({r.current_node for r in charging}))
                    for r in charging:
                        seen.add(r.robot_id)
                        self.assertIn(r.current_node, sim.graph.graph["stations"])
                        self.assertEqual(sim.traffic.reserved_nodes[r.current_node], r.robot_id)
                        self.assertIsNone(r.target)
                    self.assertEqual(len(sim.traffic.reserved_nodes), 20 + len(sim.traffic.reserved_edges))
                    sleep(1/60)
                log.seek(0)
                output = log.read()
                print(output)
                self.assertEqual(process.returncode, 0, output)
                self.assertTrue({r.robot_id for r in low} <= seen)
                self.assertTrue(all(r.current_node not in sim.graph.graph["stations"] for r in low))
                return output, peak
            finally:
                if process.poll() is None:
                    process.terminate()
