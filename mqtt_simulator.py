"""Externally controlled robots. Run main.py for the original simulation."""

import argparse
import logging
from contextlib import ExitStack
from time import monotonic

from battery import Energy
from mqtt_client import MQTTClient
from renderer import Renderer
from robot import Robot, RobotState
from robot_adapter import RobotAdapter
from traffic_manager import TrafficManager
from vda5050 import VDA5050
from warehouse import create_warehouse


class MQTTSimulator:
    def __init__(self, count=20, prefix="R", *, energy=None, initial_pct=100, faulty=()):
        self.graph = create_warehouse()
        self.traffic = TrafficManager()
        if not set(faulty) <= self.graph.graph["stations"]:
            raise ValueError(f"Unknown station in {sorted(faulty)}")
        for name in faulty:  # Only the robots know, until a charge attempt fails.
            self.graph.nodes[name]["faulty"] = True
        if not 1 <= count <= 60:
            raise ValueError("Robot count must be between 1 and 60")
        # The first two rows of robots have two clear steps each for the demo.
        starts = [f"N{row}_{col}" for row in (0, 3, 1, 4, 2, 5) for col in range(10)]
        self.robots = []
        self.adapters = []
        self._cleanup = ExitStack()
        self._blocked = set()
        for i, node in enumerate(starts[:count], 1):
            serial = f"{prefix}{i:02d}"
            robot = Robot(serial, self.graph, node, speed=5, traffic=self.traffic,
                          energy=energy, initial_pct=initial_pct)
            self.traffic.reserve_node(serial, node)
            protocol = VDA5050("WarehouseSim", serial)
            client = MQTTClient(f"warehouse-{serial}", protocol.topic("order"),
                                insecure_local=True)
            self.robots.append(robot)
            self.adapters.append(RobotAdapter(robot, protocol, client, "warehouse"))

    def start(self):
        try:
            for adapter in self.adapters:
                self._cleanup.callback(adapter.stop)
                adapter.client.start()
            deadline = monotonic() + 10
            missing = [a.robot.robot_id for a in self.adapters
                       if not a.client.wait_ready(max(0, deadline - monotonic()))]
            if missing:
                raise TimeoutError(f"MQTT subscriptions not ready: {missing}")
            print(f"{len(self.robots)} robots subscribed", flush=True)
        except BaseException:
            self.stop()
            raise

    def update(self):
        for adapter in self.adapters:
            adapter.update()
            robot = adapter.robot
            if robot.state != RobotState.WAITING:
                self._blocked.discard(robot.robot_id)
            elif robot.route and robot.waiting_time >= 3 and robot.robot_id not in self._blocked:
                self._blocked.add(robot.robot_id)
                logging.warning("%s waiting at %s for %s (reserved by %s)",
                                robot.robot_id, robot.current_node, robot.route[0],
                                self.traffic.reserved_nodes.get(robot.route[0]))

    def stop(self):
        self._cleanup.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=20, choices=range(1, 61), metavar="1-60")
    parser.add_argument("--battery-config", help="Energy model TOML shared with the fleet")
    parser.add_argument("--initial-charge", type=float, default=100, help="Initial battery percentage")
    parser.add_argument("--faulty-station", action="append", default=[], metavar="DOCK",
                        help="Simulate a dock without power (DockL1, DockL4, DockR1, DockR4), repeatable")
    args = parser.parse_args()
    simulation = MQTTSimulator(args.count, energy=Energy.load(args.battery_config),
                               initial_pct=args.initial_charge, faulty=args.faulty_station)
    simulation.start()
    try:
        Renderer(simulation.graph, simulation.robots, simulation).run()
    finally:
        simulation.stop()


if __name__ == "__main__":
    main()
