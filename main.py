import random

from warehouse import create_warehouse
from renderer import Renderer
from robot import Robot
from fleet_manager import FleetManager
from traffic_manager import TrafficManager

warehouse = create_warehouse(rows=6, cols=10, chargers=False)

fleet = FleetManager(warehouse)
traffic = TrafficManager()

nodes = list(warehouse.nodes)
robots = []

start_nodes = random.sample(nodes, 20)
for i, start_node in enumerate(start_nodes, start=1):
    robot = Robot(
        robot_id=f"R{i:02}",
        graph=warehouse,
        start_node=start_node,
        speed=random.uniform(1.0, 2.0),
        traffic=traffic,
    )
    robots.append(robot)
    traffic.reserve_node(robot.robot_id, robot.current_node)
    fleet.register_robot(robot)

for _ in range(100):
    fleet.add_task(random.choice(nodes))

renderer = Renderer(warehouse, robots, fleet)
renderer.run()
