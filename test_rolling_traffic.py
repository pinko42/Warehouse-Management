"""Safety checks independent of a running broker."""

import unittest
from queue import Queue
from time import monotonic
from unittest.mock import Mock

from fleet_service import FleetService
from robot import Robot
from robot_adapter import RobotAdapter
from traffic_manager import TrafficManager
from vda5050 import VDA5050
from warehouse import create_warehouse


class StitchingTests(unittest.TestCase):
    def setUp(self):
        self.graph = create_warehouse()
        self.traffic = TrafficManager()
        self.robot = Robot("R01", self.graph, "N0_0", speed=5, traffic=self.traffic)
        self.traffic.reserve_node("R01", "N0_0")
        self.protocol = VDA5050("WarehouseSim", "R01")
        self.client = Mock()
        self.client.messages = Queue()
        self.client.publish.return_value.rc = 0
        self.adapter = RobotAdapter(self.robot, self.protocol, self.client, "warehouse")

    def order(self, route, release, update=0, start=0):
        return self.protocol.order(self.graph, route, "job", "warehouse",
                                   release_edges=release, update_id=update, start_index=start)

    def test_in_flight_update_and_stale_replay(self):
        robot = self.robot
        self.adapter._accept(self.order(["N0_0", "N0_1", "N0_2", "N0_3"], 2))
        robot.update(0.5)
        with self.assertRaises(ValueError):
            self.adapter._accept(self.order(["N0_1", "N1_1"], 1, 1, 1))
        with self.assertRaises(ValueError):
            self.adapter._accept(self.order(["N0_2", "N1_2"], 1, 1, 0))
        update = self.order(["N0_2", "N1_2"], 1, 1, 2)
        self.adapter._accept(update)
        with self.assertRaises(ValueError):
            self.adapter._accept(update)
        self.assertEqual(robot.target, "N0_1")
        self.assertEqual(list(robot.route), ["N0_2", "N1_2"])
        self.assertEqual(self.traffic.reserved_edges, {frozenset(("N0_0", "N0_1")): "R01"})
        for _ in range(3):
            robot.update(1)
            self.adapter.update()
        state = self.client.publish.call_args.args[1]
        self.assertEqual((state["lastNodeSequenceId"], state["orderUpdateId"]), (6, 1))
        self.assertEqual(state["lastNodeId"], "N1_2")

    def test_horizon_stop_and_ownership(self):
        self.adapter._accept(self.order(["N0_0", "N0_1", "N0_2"], 1))
        self.robot.update(1)
        self.adapter.update()
        self.robot.update(10)
        self.assertEqual(self.robot.current_node, "N0_1")
        state = self.client.publish.call_args.args[1]
        self.assertTrue(state["newBaseRequest"])
        self.assertFalse(state["edgeStates"][0]["released"])
        self.assertFalse(state["nodeStates"][0]["released"])
        with self.assertRaises(ValueError):
            self.adapter._accept(self.protocol.order(self.graph, ["N0_1"], "other", "warehouse"))
        self.adapter._accept(self.order(["N0_1", "N1_1"], 1, 1, 1))
        self.traffic.reserve_node("other", "N1_1")
        self.robot.update(1)
        self.assertEqual(self.robot.current_node, "N0_1")
        self.assertFalse(self.traffic.reserved_edges)


class PlannerTests(unittest.TestCase):
    def setUp(self):
        self.now = monotonic()
        self.client = Mock()
        self.client.publish.return_value.rc = 0
        self.fleet = FleetService(self.client, expected=2, mode="rolling")
        self.planner = self.fleet.traffic

    def register(self, serial, node):
        p = VDA5050("WarehouseSim", serial)
        self.fleet.receive(p.topic("connection"), p.connection("ONLINE"), self.now)
        x, y = self.fleet.graph.nodes[node]["pos"]
        state = p.state(None, idle_node=node,
                        position=dict(mapId="warehouse", x=x, y=y, theta=0, localized=True))
        self.fleet.receive(p.topic("state"), state, self.now)
        return self.fleet.robots[serial]

    def test_permanent_block_and_released_cycle(self):
        a = self.register("R1", "N0_0")
        b = self.register("R2", "N0_1")
        task = self.fleet.enqueue("N0_1")
        for step in range(3):
            self.fleet.dispatch(self.now + step)
        self.assertEqual(task.status, "pending")
        self.client.publish.assert_not_called()
        # Existing fully released external orders cannot be withdrawn.
        for first, second in ((a, b), (b, a)):
            first.state["nodeStates"] = [dict(nodeId=second.state["lastNodeId"], released=True)]
        with self.assertLogs(level="WARNING"):
            self.fleet.dispatch(self.now)
        self.assertEqual(self.planner.cycles, {frozenset(("R1", "R2"))})
        self.client.publish.assert_not_called()

    def test_waiting_priority_and_reroute(self):
        a = self.register("R1", "N1_0")
        b = self.register("R2", "N0_1")
        for v, goal, age in ((a, "N1_2", 1), (b, "N2_1", 4)):
            task = self.fleet.enqueue(goal, v.protocol.serial_number)
            self.fleet.pending.remove(task)
            task.route = [v.state["lastNodeId"], "N1_1", goal]
            task.sequence = 0
            task.awaiting = False
            task.status = "in progress"
            task.progress_at = self.now
            v.task = task
            v.state["orderId"] = task.id
            v.waiting_since = self.now - age
        self.fleet.dispatch(self.now)
        self.assertEqual(b.task.route[1], "N1_1")
        self.assertNotIn("N1_1", a.task.route)
        self.assertEqual(self.planner.reroutes, 1)
        self.assertEqual(self.planner.nodes["N1_1"], {"R2"})
        self.assertNotIn(a.task.destination, self.planner.nodes)
        self.assertEqual(len(self.planner.edges), 2)
        self.fleet.dispatch(self.now + 1)
        self.assertEqual(self.client.publish.call_count, 2)
