import math
from collections import deque
from enum import Enum

from battery import Battery, Energy


class RobotState(Enum):
    IDLE = "IDLE"
    MOVING = "MOVING"
    WAITING = "WAITING"
    COMPLETED = "COMPLETED"


class Robot:
    def __init__(self, robot_id, graph, start_node, speed=1.0, traffic=None, *, energy=None, initial_pct=100):
        self.robot_id = robot_id
        self.graph = graph
        self.current_node = start_node
        self.position = graph.nodes[start_node]["pos"]
        self.speed = speed
        self.battery = Battery(energy or Energy(), initial_pct)
        self.traffic = traffic
        self.state = RobotState.IDLE

        self.route = deque()
        self.target = None
        self.destination = None
        self.waiting_time = 0.0
        self.paused = False

    def assign_route(self, route):
        self.destination = route[-1] if route else None
        self.route = deque(route[1:])
        self.target = None
        self.waiting_time = 0.0

        self.state = (
            RobotState.MOVING if self.route else RobotState.COMPLETED
        )

    def start_move(self, next_node):
        cost = math.dist(self.position, self.graph.nodes[next_node]["pos"])
        if self.battery.charging or cost * self.battery.model.move_wh_per_m > self.battery.wh + 1e-9:
            return False
        if self.traffic is not None and not self.traffic.request_move(
            self.robot_id, self.current_node, next_node
        ):
            return False

        self.waiting_time = 0.0
        self.target = next_node
        self.state = RobotState.MOVING
        return True

    def update(self, dt):
        # Select the next node
        if self.target is None:
            if self.paused or not self.route or self.battery.charging:
                self.battery.idle(dt)
                return

            if not self.start_move(self.route[0]):
                self.state = RobotState.WAITING
                self.battery.idle(dt)
                self.waiting_time += dt
                return

            self.route.popleft()

        x, y = self.position
        tx, ty = self.graph.nodes[self.target]["pos"]

        dx = tx - x
        dy = ty - y

        distance = math.hypot(dx, dy)
        step = self.speed * dt
        used = min(distance, step) * self.battery.model.move_wh_per_m
        self.battery.wh = max(0, self.battery.wh - used)

        # Destination node reached
        if distance <= step:
            self.position = (tx, ty)
            if self.traffic is not None:
                self.traffic.complete_move(
                    self.robot_id, self.current_node, self.target
                )
            self.current_node = self.target
            self.target = None

            print(f"{self.robot_id} reached {self.current_node}")

            if not self.route:
                self.state = RobotState.COMPLETED

        else:
            self.position = (
                x + dx / distance * step,
                y + dy / distance * step
            )
