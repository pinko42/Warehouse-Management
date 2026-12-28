from collections import deque

import networkx as nx

from robot import RobotState


AVAILABLE_STATES = (RobotState.IDLE, RobotState.COMPLETED)


class FleetManager:
    def __init__(self, graph):
        self.graph = graph
        self.robots = {}
        self.task_queue = deque()
        self._recovery_robot = None
        self._displaced_robots = {}

    def register_robot(self, robot):
        self.robots[robot.robot_id] = robot

        print(f"{robot.robot_id} registered")

    def assign_mission(self, robot_id, destination):
        robot = self.robots[robot_id]

        route = nx.shortest_path(
            self.graph,
            source=robot.current_node,
            target=destination,
            weight="weight"
        )

        robot.assign_route(route)

        print(f"{robot_id} assigned route: {route}")

    def add_task(self, destination):
        self.task_queue.append(destination)
        print(f"Task queued: {destination}")

    def assign_task(self, destination):
        if any(
            robot.destination == destination and robot.state not in AVAILABLE_STATES
            for robot in self.robots.values()
        ):
            return False

        available_robots = [
            robot for robot in self.robots.values()
            if robot.state in AVAILABLE_STATES
            and (
                robot.traffic is None
                or robot.traffic.reserved_nodes.get(destination, robot.robot_id)
                == robot.robot_id
            )
        ]

        if not available_robots:
            return False

        selected_robot = min(
            available_robots,
            key=lambda robot: nx.shortest_path_length(
                self.graph,
                source=robot.current_node,
                target=destination,
                weight="weight"
            )
        )

        self.assign_mission(
            selected_robot.robot_id,
            destination
        )

        return True

    def reroute_robot(self, robot):
        available_graph = self.graph.copy()
        available_graph.remove_nodes_from(
            node for node, owner in robot.traffic.reserved_nodes.items()
            if owner != robot.robot_id
        )
        available_graph.remove_edges_from(
            tuple(edge) for edge, owner in robot.traffic.reserved_edges.items()
            if owner != robot.robot_id
        )

        try:
            route = nx.shortest_path(
                available_graph,
                source=robot.current_node,
                target=robot.destination,
                weight="weight"
            )
        except (nx.NetworkXNoPath, nx.NodeNotFound):
            robot.waiting_time = 0.0
            return

        robot.assign_route(route)
        print(f"{robot.robot_id} rerouted: {route}")

    def _finish_recovery(self):
        for robot in self.robots.values():
            robot.paused = False

        for robot, previous_state in self._displaced_robots.items():
            if previous_state in AVAILABLE_STATES:
                robot.state = previous_state
            else:
                self.assign_mission(robot.robot_id, robot.destination)

        self._displaced_robots.clear()
        self._recovery_robot = None

    def _advance_recovery(self):
        robot = self._recovery_robot
        if any(member.target is not None for member in self.robots.values()):
            return

        if robot.current_node == robot.destination:
            self._finish_recovery()
            return

        route = nx.shortest_path(
            self.graph, robot.current_node, robot.destination, weight="weight"
        )
        next_node = route[1]
        traffic = robot.traffic
        if next_node not in traffic.reserved_nodes:
            if not robot.start_move(next_node):
                self._finish_recovery()
            return

        # Work back from the nearest vacancy to clear the next node one move at a time.
        # The recovering robot stays in place until the vacancy reaches its route.
        accessible = nx.subgraph_view(
            self.graph, filter_node=lambda node: node != robot.current_node
        )
        for occupied, neighbor in nx.bfs_edges(accessible, next_node):
            if neighbor in traffic.reserved_nodes:
                continue
            blocker = self.robots.get(traffic.reserved_nodes.get(occupied))
            if blocker is None or blocker.traffic is not traffic:
                continue

            previous_state = blocker.state
            if blocker.start_move(neighbor):
                self._displaced_robots.setdefault(blocker, previous_state)
                print(f"{blocker.robot_id} yielding to {robot.robot_id} via {neighbor}")
                return

        self._finish_recovery()

    def update(self):
        if self._recovery_robot is not None:
            self._advance_recovery()
            return

        blocked = []
        for robot in self.robots.values():
            if robot.state == RobotState.WAITING and robot.waiting_time >= 3.0:
                self.reroute_robot(robot)
                if robot.state == RobotState.WAITING:
                    blocked.append(robot)

        if blocked and all(
            robot.state != RobotState.MOVING for robot in self.robots.values()
        ):
            self._recovery_robot = blocked[0]
            self._displaced_robots[blocked[0]] = blocked[0].state
            for robot in self.robots.values():
                robot.paused = True
            self._advance_recovery()
            return

        for _ in range(len(self.task_queue)):
            if not any(robot.state in AVAILABLE_STATES for robot in self.robots.values()):
                break
            if self.assign_task(self.task_queue[0]):
                self.task_queue.popleft()
            else:
                self.task_queue.rotate(-1)
