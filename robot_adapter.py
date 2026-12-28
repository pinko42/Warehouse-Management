"""Single-robot VDA 5050 bridge. All robot access happens on the simulation thread."""

import logging
import math
from queue import Empty
from time import monotonic

from jsonschema import ValidationError

from robot import RobotState
from vda5050 import LOW_ENERGY


class OrderError(ValueError):
    """A rejection carrying its VDA 5050 errorType (section 6.1.4, table 9)."""

    def __init__(self, reason, kind="VALIDATION_FAILURE", level="WARNING"):
        super().__init__(reason)
        self.kind = kind
        self.level = level


class RobotAdapter:
    def __init__(self, robot, protocol, client, map_id):
        if robot.traffic is None or robot.robot_id != protocol.serial_number:
            raise ValueError("Expected a traffic-managed robot with matching serial number")
        self.robot = robot
        self.protocol = protocol
        self.client = client
        self.map_id = map_id
        self.order = None
        self.index = 0
        self.base_end = 0
        self.errors = {}  # Latest error per type, cleared by the next accepted order.
        self._seen = set()
        self._received = None
        self._charge_started = False
        self._charge_failed = False
        self._position = robot.position
        self._heading = 0.0
        self._online = False
        self._last_status = None
        self._next_report = 0
        client.set_will(protocol.topic("connection"),
                        protocol.connection("CONNECTION_BROKEN"), retain=True)

    def _connection(self, status):
        return self.protocol.publish(self.client, "connection", self.protocol.connection(status))

    def _accept(self, order):
        self.protocol.validate("order", order)
        oid = order["orderId"]
        robot = self.robot
        battery = robot.battery
        if battery.charging:
            raise OrderError("Charging in progress", "OTHER_ORDER_ACTIVE")
        update = order["orderUpdateId"]
        if not oid.strip():
            raise ValueError("Empty order ID")
        if self.order and oid == self.order["orderId"] and update <= self.order["orderUpdateId"]:
            raise OrderError("Outdated or duplicate order update",
                             "SAME_ORDER_UPDATE_ID" if update == self.order["orderUpdateId"]
                             else "OUTDATED_ORDER_UPDATE")
        if update:
            # Higher IDs may skip numbers: a refused update is resent under a new one.
            if not self.order or oid != self.order["orderId"]:
                raise ValueError("Unexpected order update")
            start = self.base_end
            if not order["nodes"] or order["nodes"][0] != self.order["nodes"][start]:
                raise ValueError("Update does not preserve the stitching node")
        else:
            if oid in self._seen:
                raise ValueError("Duplicate order")
            self._seen.add(oid)
            if (robot.state not in (RobotState.IDLE, RobotState.COMPLETED)
                    or (self.order and self.index < len(self.order["nodes"]) - 1)):
                raise OrderError("Robot already has an active order", "OTHER_ORDER_ACTIVE")
            start = 0
        route = [node["nodeId"] for node in order["nodes"]]
        if not route or (not update and route[0] != robot.current_node):
            raise OrderError("Wrong route start", "START_NODE_OUT_OF_RANGE")
        if any(key not in robot.graph for key in route):
            raise OrderError("Unknown node", "NO_ROUTE_TO_TARGET")
        length = sum(edge["released"] for edge in order["edges"])
        nodes, edges = self.protocol.route_elements(robot.graph, route, self.map_id, start, length)
        actions = order["nodes"][-1]["actions"]
        dock = robot.graph.nodes[route[-1]].get("charger", False)
        if dock:
            if battery.percent >= battery.model.resume_pct:
                raise ValueError("Battery already charged")
            if not actions or not actions[0]["actionId"]:
                raise ValueError("Station requires startCharging")
            nodes[-1]["actions"] = [self.protocol.charge_action(actions[0]["actionId"])]
        if update and self.order["nodes"][start]["actions"]:
            raise ValueError("Cannot extend a terminal charging action")
        if order["nodes"] != nodes or order["edges"] != edges:
            raise ValueError("Invalid sequence, release flags, map or unsupported action")
        if set(order) - {"headerId", "timestamp", "version", "manufacturer",
                         "serialNumber", "orderId", "orderUpdateId", "nodes", "edges"}:
            raise OrderError("Unsupported order options", "UNSUPPORTED_PARAMETER", "CRITICAL")
        remaining = route
        if update:
            prefix = [n["nodeId"] for n in self.order["nodes"][self.index:start]]
            remaining = prefix + route
        if not battery.model.affordable(robot.graph, remaining, battery.percent,
                                        dock=dock, position=robot.position):
            raise OrderError("Insufficient battery for route", LOW_ENERGY)
        # A low robot takes no new work, but it may still make way by one step.
        if not update and not dock and len(route) > 2 and battery.percent <= battery.model.low_pct:
            raise OrderError("Low battery, charging required", LOW_ENERGY)
        if update:
            # Keep the in-flight target and previously released steps intact.
            order = dict(order, nodes=self.order["nodes"][:start] + nodes,
                         edges=self.order["edges"][:start] + edges)
            robot.route.extend(route[1:length + 1])
            robot.destination = route[length]
            if robot.target is None:
                robot.state = RobotState.MOVING if robot.route else RobotState.COMPLETED
        else:
            robot.assign_route(route[:length + 1])
            self.index = 0
            self._charge_started = self._charge_failed = False
        self.base_end = start + length
        self.order = order
        self.errors.clear()
        self._last_status = None

    def _start_charging(self):
        if (self.order and not self._charge_started and self.index == len(self.order["nodes"]) - 1
                and self.order["nodes"][-1]["actions"] and self.robot.target is None):
            self._charge_started = True
            node = self.robot.current_node
            if self.robot.graph.nodes[node].get("faulty"):
                self._charge_failed = True
                self.errors["CHARGING_FAILED"] = self.protocol.error(
                    "CHARGING_FAILED", f"{node} delivers no power", "URGENT",
                    actionId=self.order["nodes"][-1]["actions"][0]["actionId"], nodeId=node)
            else:
                self.robot.battery.charging = True

    def _reject(self, message, exc):
        logging.warning("%s rejected order: %s", self.robot.robot_id, str(exc).splitlines()[0])
        kind = getattr(exc, "kind", "VALIDATION_FAILURE")
        level = getattr(exc, "level", "WARNING")
        fields = message if isinstance(message, dict) else {}
        references = {k: fields[k] for k in ("orderId", "orderUpdateId") if k in fields}
        self.errors[kind] = self.protocol.error(kind, str(exc).splitlines()[0], level, **references)
        self._last_status = None

    def _drain(self):
        for _ in range(8):  # Bound work per frame even if the sender floods the queue.
            try:
                topic, message = self.client.messages.get_nowait()
            except Empty:
                break
            if topic == self.protocol.topic("order"):
                if message == self._received:
                    continue  # An identical redelivery is ignored without an error.
                try:
                    self._accept(message)
                    self._received = message
                except (ValidationError, ValueError) as exc:
                    self._reject(message, exc)

    def update(self):
        """Called once per frame by Renderer after Robot.update(dt)."""
        robot = self.robot
        x, y = robot.position
        if robot.position != self._position:
            self._heading = math.atan2(y - self._position[1], x - self._position[0])
            self._position = robot.position
        if self.order and robot.current_node != self.order["nodes"][self.index]["nodeId"]:
            self.index += 1

        if (self.order and self.index == self.base_end
                and self.base_end < len(self.order["nodes"]) - 1):
            robot.state = RobotState.WAITING
        self._start_charging()
        if not self.client.wait_ready():
            if self._online:
                logging.warning("%s lost MQTT connection", robot.robot_id)
            self._online = False
            return
        try:
            if not self._online:
                if self._connection("ONLINE").rc:
                    return
                self._online = True
                self._last_status = None
            self._drain()
            self._start_charging()
            battery = robot.battery
            driving = robot.target is not None and robot.state == RobotState.MOVING
            status = (self.order and self.order["orderId"], self.index, robot.state, driving,
                      battery.charging, battery.percent <= battery.model.low_pct)
            now = monotonic()
            if status == self._last_status and now < self._next_report:
                return
            state = self.protocol.state(
                self.order, node_index=self.index, idle_node=robot.current_node,
                charge=battery.percent, charging=battery.charging,
                charge_failed=self._charge_failed, errors=self.errors.values(),
                driving=driving, position={"x": x, "y": y, "theta": self._heading,
                                           "localized": True, "mapId": self.map_id},
            )
            if not self.protocol.publish(self.client, "state", state).rc:
                self._last_status = status
                self._next_report = now + (0.25 if driving or battery.charging else 1.0)
        except ConnectionError:  # Connection dropped after wait_ready().
            self._online = False

    def stop(self):
        try:
            if self.client.wait_ready():
                info = self._connection("OFFLINE")
                info.wait_for_publish(timeout=2)
                if not info.is_published():
                    logging.warning("%s OFFLINE acknowledgement timed out", self.robot.robot_id)
        except (ConnectionError, RuntimeError):
            logging.warning("%s disconnected before OFFLINE acknowledgement", self.robot.robot_id)
        finally:
            self.client.stop()
