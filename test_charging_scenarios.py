"""End-to-end charging scenarios on a virtual clock and an in-memory message bus.

Robots, adapters, planner and message validation are the real ones. Only the
broker and the clock are replaced, so minutes of operation take seconds.
"""

import contextlib
import io
import json
import random
import unittest
from datetime import UTC, datetime, timedelta
from queue import Queue
from types import SimpleNamespace
from unittest.mock import patch

import fleet_service
import mqtt_simulator
import robot_adapter
import vda5050
from battery import Energy

EPOCH = datetime(2026, 1, 1, tzinfo=UTC)
TICK = 0.05


class World:
    def __init__(self, test, starts=None, *, count=20, charge=100, energy=None,
                 robot_energy=None, faulty=(), unavailable=(), mode="rolling"):
        self.now = 1000.0
        self.clients = []
        self.log = []
        world = self

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return EPOCH + timedelta(seconds=world.now)

        class Bus:
            def __init__(self, client_id, topics=None, **_):
                self.topics = [topics] if isinstance(topics, str) else list(topics or [])
                self.messages = Queue()
                world.clients.append(self)

            def set_will(self, *args, **kwargs):
                pass

            def wait_ready(self, timeout=0):
                return True

            def publish(self, topic, payload, **_):
                world.log.append((topic, payload))
                raw = json.dumps(payload)
                for client in world.clients:
                    if any(t == topic or ("+" in t and t.rsplit("/", 1)[1] == topic.rsplit("/", 1)[1])
                           for t in client.topics):
                        client.messages.put((topic, json.loads(raw)))
                return SimpleNamespace(rc=0)

        for target, name, value in (
                (fleet_service, "time", lambda: (EPOCH + timedelta(seconds=self.now)).timestamp()),
                (robot_adapter, "monotonic", lambda: self.now),
                (vda5050, "datetime", Clock), (mqtt_simulator, "MQTTClient", Bus)):
            test.enterContext(patch.object(target, name, value))
        self.test = test
        self.sim = mqtt_simulator.MQTTSimulator(len(starts) if starts else count,
                                                energy=robot_energy or energy, faulty=faulty)
        self.robots = self.sim.robots
        if starts:
            self.sim.traffic.reserved_nodes.clear()
            for robot, node in zip(self.robots, starts, strict=True):
                robot.current_node = node
                robot.position = self.sim.graph.nodes[node]["pos"]
                self.sim.traffic.reserve_node(robot.robot_id, node)
        charges = charge if isinstance(charge, (list, tuple)) else [charge] * len(self.robots)
        for robot, percent in zip(self.robots, charges, strict=True):
            robot.battery.wh = percent * robot.battery.model.capacity_wh / 100
        root = fleet_service.ROOT
        self.fleet = fleet_service.FleetService(
            Bus("fleet", [f"{root}/+/connection", f"{root}/+/state"]), len(self.robots),
            mode=mode, energy=energy, unavailable=unavailable)

    def enqueue(self, *args):
        task = self.fleet.enqueue(*args)
        task.queued_at = self.now
        return task

    def step(self):
        self.now += TICK
        with contextlib.redirect_stdout(io.StringIO()):
            for robot in self.robots:
                robot.update(TICK)
        self.sim.update()
        messages = self.fleet.client.messages
        while not messages.empty():
            self.fleet.receive(*messages.get(), self.now)
        self.fleet.dispatch(self.now)
        self.check_safety()

    def check_safety(self):
        """Exclusive nodes, edges and docks at every simulated instant."""
        moving = [r for r in self.robots if r.target]
        traffic = self.sim.traffic
        self.test.assertEqual(len(traffic.reserved_nodes), len(self.robots) + len(moving))
        self.test.assertEqual(len(traffic.reserved_edges), len(moving))
        self.test.assertEqual(len({r.position for r in self.robots}), len(self.robots))
        for r in self.robots:
            if r.battery.charging:
                self.test.assertIsNone(r.target)
                self.test.assertIn(r.current_node, self.sim.graph.graph["stations"])

    def run_until(self, done, limit=60):
        end = self.now + limit
        while not done():
            self.test.assertLess(self.now, end, self.fleet.summary(self.now))
            self.step()

    def sent(self, kind):
        return [m for topic, m in self.log if topic.endswith("/" + kind)]


class ScenarioTests(unittest.TestCase):
    def test_boxed_in_robot(self):
        """Idle robots around a low one move aside, and a blocked dock mouth clears."""
        w = World(self, ["N5_8", "N5_7", "N5_9", "N4_8", "N4_9"], charge=[20, 90, 90, 90, 90])
        w.run_until(lambda: w.fleet.charges == 1)
        w.run_until(lambda: not any(v.task for v in w.fleet.robots.values()))
        self.assertGreaterEqual(w.robots[0].battery.percent, 75)
        self.assertNotIn(w.robots[0].current_node, w.fleet.stations)

    def test_simultaneous_requests(self):
        """Eight low robots share four docks, and nobody is assigned an occupied one."""
        w = World(self, [f"N{r}_{c}" for r in (2, 3) for c in (1, 3, 6, 8)], charge=[12] * 8)
        peak = 0
        while w.fleet.charges < 8:
            self.assertLess(w.now, 1200)
            w.step()
            docks = [v.task.destination for v in w.fleet.robots.values()
                     if v.task and v.task.kind == "charge"]
            self.assertEqual(len(docks), len(set(docks)))
            peak = max(peak, sum(r.battery.charging for r in w.robots))
        self.assertGreaterEqual(peak, 2)
        # Charged robots take normal missions again.
        w.run_until(lambda: not any(v.task for v in w.fleet.robots.values()))
        tasks = [w.enqueue(f"N5_{c}") for c in range(8)]
        w.run_until(lambda: all(t.status == "completed" for t in tasks))

    def test_backlog_does_not_trap_charged_robots(self):
        """Docks clear even if every node is the goal of a waiting mission."""
        w = World(self, [f"N{r}_{c}" for r in (2, 3) for c in (1, 3, 6, 8)], charge=[12] * 8)
        for node in sorted(set(w.fleet.graph) - w.fleet.stations):
            w.enqueue(node)
        w.run_until(lambda: w.fleet.charges >= 8, limit=90)

    def test_shortage_during_mission(self):
        """The unreleased horizon is redirected to a dock and the work is kept."""
        w = World(self, ["N0_4"], charge=60)
        task = w.enqueue("N5_4")
        w.run_until(lambda: w.robots[0].current_node == "N1_4")
        first = task.id
        # A sudden loss right after telemetry: the update in flight is refused, the
        # fleet falls back to the accepted base and then redirects the robot.
        w.robots[0].battery.wh = 9
        with self.assertLogs(level="WARNING") as logs:
            w.run_until(lambda: w.robots[0].battery.charging)
        self.assertTrue(any("refused update" in line for line in logs.output))
        self.assertEqual(w.fleet.traffic.diversions, 1)
        self.assertNotEqual(task.id, first)
        self.assertEqual(task.status, "pending")
        redirected = [o for o in w.sent("order") if o["orderId"] == first][-1]
        self.assertGreater(redirected["orderUpdateId"], 0)
        self.assertEqual(redirected["nodes"][-1]["actions"][0]["actionType"], "startCharging")
        w.run_until(lambda: task.status == "completed")

    def test_refusal_is_reported_and_released(self):
        """A robot with stricter limits refuses, then charges and does the work."""
        w = World(self, ["N0_4"], charge=35, energy=Energy(), robot_energy=Energy(low_pct=40))
        task = w.enqueue("N0_6")
        with self.assertLogs(level="WARNING"):
            w.run_until(lambda: task.status == "completed")
        errors = [e for s in w.sent("state") for e in s["errors"]]
        self.assertEqual({(e["errorType"], e["errorLevel"]) for e in errors},
                         {("INSUFFICIENT_BATTERY", "WARNING")})
        self.assertEqual({r["referenceKey"] for r in errors[0]["errorReferences"]},
                         {"orderId", "orderUpdateId"})
        self.assertFalse(w.sent("state")[-1]["errors"])
        self.assertEqual(w.fleet.charges, 1)

    def test_faulty_dock(self):
        """startCharging FAILED closes the station and sends the robot elsewhere."""
        w = World(self, ["N1_1"], charge=20, faulty=["DockL1"])
        with self.assertLogs(level="WARNING") as logs:
            w.run_until(lambda: w.fleet.charges == 1)
        self.assertTrue(any("closing station" in line for line in logs.output))
        self.assertEqual(w.fleet.unavailable, {"DockL1"})
        statuses = [a["actionStatus"] for s in w.sent("state") for a in s["actionStates"]]
        self.assertIn("FAILED", statuses)
        self.assertIn("CHARGING_FAILED", {e["errorType"] for s in w.sent("state") for e in s["errors"]})
        self.assertEqual(w.robots[0].current_node, "DockL4")

    def test_unavailable_docks(self):
        """Closed docks are never used, and with none left low robots stay parked."""
        w = World(self, ["N1_1"], charge=20, unavailable=["DockL1", "DockL4"])
        w.run_until(lambda: w.robots[0].battery.charging)
        self.assertEqual(w.robots[0].current_node, "DockR1")
        with self.assertLogs(level="ERROR"):
            closed = World(self, ["N1_1"], charge=20,
                           unavailable=["DockL1", "DockL4", "DockR1", "DockR4"])
        task = closed.enqueue("N0_1")
        for _ in range(200):
            closed.step()
        self.assertEqual(task.status, "pending")
        self.assertFalse(closed.sent("order"))
        with self.assertRaises(ValueError):
            closed.fleet.close_stations(["N0_0"])

    def test_waits_for_near_dock(self):
        """A far dock is no option if reaching it would leave no energy for traffic."""
        small = Energy(capacity_wh=30, charge_wh_per_s=3, low_pct=40)
        w = World(self, ["N3_5", "DockR1", "DockR4"], charge=[28, 40, 40], energy=small)
        for robot in w.robots[1:]:
            robot.battery.charging = True
        w.run_until(lambda: w.fleet.robots and w.robots[0].battery.charging)
        # DockL4 was free all along, but needs 8.25 of the 8.4 Wh on board.
        topic = w.sim.adapters[0].protocol.topic("order")
        docks = {m["nodes"][-1]["nodeId"] for t, m in w.log if t == topic}
        self.assertEqual(docks, {"DockR4"})

    def test_dry_robot_releases_its_dock(self):
        """A robot that runs flat on its way must not keep the only dock reserved."""
        w = World(self, ["N1_5", "N3_1"], charge=[20, 24],
                  unavailable=["DockL4", "DockR1", "DockR4"])
        w.run_until(lambda: w.robots[0].current_node == "N1_4")
        w.robots[0].battery.wh = 0.1
        with self.assertLogs(level="WARNING"):  # The dry robot's trip times out.
            w.run_until(lambda: w.fleet.charges == 1)
        self.assertGreater(w.robots[1].battery.percent, 75)
        self.assertTrue(w.fleet.stranded(w.fleet.robots["R01"]))

    def test_queue_at_dock_mouth(self):
        """Low robots waiting around the only dock must let the charged one leave it."""
        starts = ["DockL1", "N0_0", "N1_1", "N2_0"]
        w = World(self, starts, charge=[90, 15, 14, 13], unavailable=["DockL4", "DockR1", "DockR4"])
        w.run_until(lambda: w.fleet.charges == 3, limit=120)
        self.assertFalse(any(w.fleet.stranded(v) for v in w.fleet.robots.values()))

    def lose_order(self, number, offline=0):
        """Deliver every order but one. Orders are QoS 0, so the broker never repeats them."""
        w = World(self, ["N0_4"])
        publish = w.fleet.client.publish
        sent = []

        def lossy(topic, payload, **options):
            sent.append(payload)
            if len(sent) != number:
                return publish(topic, payload, **options)
            if offline:
                w.sim.adapters[0].client.wait_ready = lambda timeout=0: w.now > until
                protocol = w.sim.adapters[0].protocol
                publish(protocol.topic("connection"), protocol.connection("CONNECTION_BROKEN"))
            return SimpleNamespace(rc=0)

        until = w.now + offline
        w.fleet.client.publish = lossy
        tasks = [w.enqueue("N0_9"), w.enqueue("N3_9")]
        w.run_until(lambda: all(t.status == "completed" for t in tasks))
        self.assertGreater(len(sent), number)
        return w

    def test_lost_order(self):
        self.lose_order(1)

    def test_lost_update(self):
        self.lose_order(3)

    def test_order_lost_in_long_outage(self):
        with self.assertLogs(level="WARNING"):
            self.lose_order(1, offline=12)

    def test_infeasible_mission(self):
        """A goal beyond the battery range is refused without any charging loop."""
        w = World(self, ["N1_1"], charge=100, energy=Energy(capacity_wh=10))
        near, far = w.enqueue("N1_2"), w.enqueue("N0_5")
        with self.assertLogs(level="WARNING"):
            w.run_until(lambda: near.status == "completed" and far.status == "failed")
        self.assertEqual({o["orderId"] for o in w.sent("order")}, {near.id})

    def test_redelivery_and_stale_update(self):
        w = World(self, ["N0_4"])
        w.enqueue("N0_9")
        w.run_until(lambda: w.robots[0].current_node == "N0_6")
        orders = w.sent("order")
        topic = w.sim.adapters[0].protocol.topic("order")
        w.sim.adapters[0].client.messages.put((topic, json.loads(json.dumps(orders[-1]))))
        w.step()
        self.assertFalse(w.sim.adapters[0].errors)
        w.sim.adapters[0].client.messages.put((topic, orders[0]))
        with self.assertLogs(level="WARNING"):
            w.step()
        self.assertEqual(list(w.sim.adapters[0].errors), ["OUTDATED_ORDER_UPDATE"])


class EnduranceTests(unittest.TestCase):
    def endurance(self, seed, low, high, seconds=240, **options):
        rng = random.Random(seed)
        w = World(self, charge=[rng.uniform(low, high) for _ in range(20)], **options)
        fleet, start = w.fleet, w.now
        done_at_midpoint = 0
        while w.now < start + seconds:
            open_goals = {t.destination for t in fleet.tasks.values() if t.status != "completed"}
            if fleet.ready() and len(open_goals) < 14:
                choices = sorted(set(fleet.graph) - fleet.stations - fleet.protected_stops()
                                 - set(fleet.reservations()) - open_goals)
                if choices:
                    w.enqueue(rng.choice(choices))
            w.step()
            if w.now < start + seconds / 2:
                done_at_midpoint = sum(t.status == "completed" for t in fleet.tasks.values())
        print(fleet.summary(w.now), f"min_soc={min(r.battery.percent for r in w.robots):.1f}")
        done = sum(t.status == "completed" for t in fleet.tasks.values())
        self.assertFalse(any(t.status == "failed" for t in fleet.tasks.values()))
        self.assertFalse(any(fleet.stranded(v) for v in fleet.robots.values()))
        self.assertTrue(all(r.battery.wh > 0 for r in w.robots))
        self.assertGreater(done - done_at_midpoint, 0.6 * done_at_midpoint, "Throughput collapsed")
        return fleet

    def test_continuous_mixed_charge(self):
        self.assertGreater(self.endurance(1, 26, 100).charges, 20)

    def test_everyone_low(self):
        self.assertGreater(self.endurance(6, 10, 24).charges, 20)

    def test_with_faulty_dock(self):
        fleet = self.endurance(9, 26, 60, faulty=["DockL1"])
        self.assertEqual(fleet.unavailable, {"DockL1"})
        self.assertGreater(fleet.charges, 15)


if __name__ == "__main__":
    unittest.main()
