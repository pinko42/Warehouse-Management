"""Independent MQTT dispatcher for the warehouse simulator's navigation subset."""

import argparse
import logging
import random
from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import datetime
from queue import Empty
from time import monotonic, sleep, time
from uuid import uuid4

import networkx as nx
from jsonschema import ValidationError

from battery import Energy
from mqtt_client import MQTTClient
from vda5050 import LOW_ENERGY, VDA5050
from warehouse import create_warehouse
from rolling_traffic import RollingTraffic

STALE = 4
ACK_TIMEOUT = 5
RESEND_AFTER = 2  # Orders are QoS 0. Robots ignore an exact repetition.
PROGRESS_TIMEOUT = 20
DOCK_TURNAROUND = 15  # Seconds to enter and clear a dock, excluding charging itself.
DETOUR = 1.5  # Allowed length of a dock trip in traffic, relative to the shortest one.
ROOT = "vda5050/v3/WarehouseSim"


@dataclass
class Task:
    destination: str
    id: str = field(default_factory=lambda: uuid4().hex)
    status: str = "pending"
    serial: str = ""
    route: list = field(default_factory=list)
    progress_at: float = 0
    sequence: int = -1
    base_end: int = 0
    update_id: int = 0
    awaiting: bool = True
    sent_at: float = 0
    queued_at: float = field(default_factory=monotonic)
    queue_delay: float = 0
    stopped: float = 0
    kind: str = "work"  # Or the internal trips "charge", "exit" and "yield".
    directed: bool = False
    last_update: int = 0  # Highest ID sent. Refused IDs are never used again.
    accepted: tuple | None = None  # Route, base end and update ID before the last update.
    message: dict | None = None  # Last order sent, for repeating it if it got lost.
    repeated_at: float = 0


@dataclass
class Vehicle:
    protocol: VDA5050
    connection: str = "OFFLINE"
    state: dict = field(default_factory=dict)
    last_update: float = float("-inf")
    waiting_since: float | None = None
    stamp: float = 0
    task: Task | None = None
    needs_charge: bool = False
    retry_at: float = float("-inf")
    online_at: float = float("-inf")

    @property
    def soc(self):
        return self.state["powerSupply"]["stateOfCharge"]

    def fresh(self, now):
        return self.connection == "ONLINE" and now - self.last_update < STALE

    def available(self, now):
        return (self.fresh(now) and now >= self.retry_at and not self.task and self.operational()
                and not self.state["powerSupply"]["charging"]
                and not self.state["driving"] and not self.state["nodeStates"]
                and not self.state["edgeStates"])

    def operational(self):
        s = self.state
        # WARNING and URGENT errors, such as a refused order, permit new orders.
        return (s["operatingMode"] == "AUTOMATIC"
                and not any(e["errorLevel"] in ("CRITICAL", "FATAL") for e in s["errors"])
                and s["safetyState"]["activeEmergencyStop"] == "NONE"
                and not s["safetyState"]["fieldViolation"])


class FleetService:
    def __init__(self, client, expected=20, prefix="R", mode="baseline", energy=None,
                 unavailable=()):
        self.client = client
        self.expected = expected
        self.prefix = prefix
        self.graph = create_warehouse()
        self.energy = energy or Energy()
        self.stations = self.graph.graph["stations"]
        self.approaches = {n for dock in self.stations for n in self.graph.neighbors(dock)}
        self.unavailable = set()
        self.charges = 0
        self._stranded = set()
        self.queued = {}  # Low robots by node that found no way to a free dock.
        self.robots = {}
        self.tasks = {}
        self.pending = deque()
        self.started = None
        self.traffic = RollingTraffic(self) if mode == "rolling" else None
        self.close_stations(unavailable)

    def close_stations(self, names):
        """Stop using docks, and plan every return trip to the remaining ones."""
        if not set(names) <= self.stations:
            raise ValueError(f"Unknown station in {sorted(names)}")
        self.unavailable |= set(names)
        usable = self.stations - self.unavailable
        if not usable:
            logging.error("No usable charging station remains")
            return
        distances = nx.multi_source_dijkstra_path_length(self.graph, usable, weight="weight")
        nx.set_node_attributes(self.graph, distances, "charger_distance")
        worst = 100 * max(map(self.dock_reserve, distances)) / self.energy.capacity_wh
        if worst > self.energy.resume_pct - 10:
            logging.warning("Battery too small for this warehouse: %.0f%% needed to reach a dock", worst)

    def enqueue(self, destination, serial=""):
        if destination not in self.graph or destination in self.stations:
            raise ValueError(f"Unknown destination {destination}")
        if serial and not self.traffic:
            raise ValueError("Directed missions require rolling mode")
        task = Task(destination, serial=serial, directed=bool(serial))
        self.tasks[task.id] = task
        self.pending.append(task)
        return task

    def receive(self, topic, msg, now):
        base, serial, kind = topic.rsplit("/", 2)
        if base != ROOT or not serial.startswith(self.prefix) or kind not in ("connection", "state"):
            return
        vehicle = self.robots.get(serial)
        if vehicle is None:
            if kind != "connection":
                return
            vehicle = Vehicle(VDA5050("WarehouseSim", serial))
        vehicle.protocol.validate(kind, msg)
        stamp = datetime.fromisoformat(msg["timestamp"]).timestamp()
        if kind == "connection":
            status = msg["connectionState"]
            if status == "ONLINE" or serial in self.robots:
                if vehicle.connection == "ONLINE" and status != "ONLINE":
                    logging.warning("%s %s; retaining known reservations", serial, status)
                self.robots[serial] = vehicle
                vehicle.connection = status
                # Require fresh telemetry after every connection transition.
                vehicle.last_update = float("-inf")
                if status == "ONLINE":
                    vehicle.online_at = now
                    vehicle.stamp = max(vehicle.stamp, stamp - 0.001)
            return
        age = time() - stamp
        if vehicle.connection != "ONLINE" or abs(age) >= STALE or stamp <= vehicle.stamp:
            return
        pos = msg.get("mobileRobotPosition") or {}
        node = msg["lastNodeId"]
        if (node not in self.graph or not pos.get("localized") or pos.get("mapId") != "warehouse"
                or any(n["nodeId"] not in self.graph for n in msg["nodeStates"])):
            return
        if not msg["driving"] and (pos["x"], pos["y"]) != self.graph.nodes[node]["pos"]:
            return
        task = vehicle.task
        if task and msg["orderId"] == task.id:
            if (msg["orderUpdateId"] != task.update_id
                    and not self._update_refused(vehicle, task, msg, now)):
                return
            seq = msg["lastNodeSequenceId"]
            if (seq < task.sequence or seq not in range(0, 2 * task.base_end + 1, 2)
                    or task.route[int(seq // 2)] != node):
                return
        if vehicle.waiting_since is not None and task and (msg["driving"] or not msg["nodeStates"]):
            task.stopped += now - vehicle.waiting_since
        if msg["nodeStates"] and not msg["driving"]:
            if vehicle.waiting_since is None:
                vehicle.waiting_since = now
        else:
            vehicle.waiting_since = None
        vehicle.state = msg
        vehicle.stamp = stamp
        vehicle.last_update = now - max(0, age)
        if not task:
            return
        if msg["orderId"] != task.id:
            if not task.update_id:
                self._check_refusal(vehicle, task, now)
            return
        task.awaiting = False
        task.message = None
        if seq > task.sequence:
            task.sequence = seq
            task.progress_at = now
            if task.status == "assigned":
                task.status = "in progress"
        if (seq == 2 * (len(task.route) - 1) and node == task.destination
                and not msg["driving"] and not msg["nodeStates"] and not msg["edgeStates"]):
            if task.kind == "charge":
                result = next((a["actionStatus"] for a in msg["actionStates"]
                               if a["actionId"] == task.id), None)
                if result not in ("FINISHED", "FAILED"):
                    return
                if msg["powerSupply"]["charging"]:
                    task.progress_at = now
                    return
                if result == "FINISHED" and vehicle.soc + 0.01 >= self.energy.resume_pct:
                    self.charges += 1
                    vehicle.needs_charge = False
                else:
                    # Failed to start, or stopped early. Try another dock.
                    logging.warning("%s could not charge at %s, closing station", task.serial, node)
                    vehicle.needs_charge = True
                    self.close_stations([node])
            # A definitive late completion also resolves a timed-out reservation.
            task.status = "completed"
            vehicle.task = None

    @staticmethod
    def _refusal(task, msg):
        """The error with which a robot rejected exactly the last sent message, if any."""
        wanted = {"orderId": task.id, "orderUpdateId": str(task.update_id)}
        for error in msg["errors"]:
            refs = {r["referenceKey"]: r["referenceValue"] for r in error.get("errorReferences", ())}
            if wanted.items() <= refs.items():
                return error
        return None

    def _update_refused(self, vehicle, task, msg, now):
        """Return to the previous base, which the robot still holds."""
        if not task.accepted or msg["orderUpdateId"] != task.accepted[2]:
            return False
        error = self._refusal(task, msg)
        if not error:
            return False
        logging.warning("%s refused update %s of %s: %s", task.serial, task.update_id, task.id,
                        error["errorType"])
        task.route, task.base_end, task.update_id = task.accepted
        task.accepted = None
        vehicle.retry_at = now + 1
        return True

    def _check_refusal(self, vehicle, task, now):
        """A robot that refused a new order never owned its route, so release it."""
        error = self._refusal(task, vehicle.state)
        if not error:
            return
        logging.warning("%s refused %s: %s", task.serial, task.id, error["errorType"])
        vehicle.task = None
        vehicle.retry_at = now + ACK_TIMEOUT
        if task.kind != "work":
            return
        if error["errorType"] == LOW_ENERGY:
            vehicle.needs_charge = vehicle.soc < self.energy.resume_pct - 1
            self.requeue(task)
        else:
            task.status = "failed"

    def requeue(self, task):
        """Return work to the front of the queue under a new order ID."""
        del self.tasks[task.id]
        fresh = Task(task.destination, queued_at=task.queued_at, stopped=task.stopped,
                     serial=task.serial if task.directed else "", directed=task.directed)
        vars(task).update(vars(fresh))
        self.tasks[task.id] = task
        self.pending.appendleft(task)

    def expire(self, now):
        for vehicle in self.robots.values():
            task = vehicle.task
            if task and task.awaiting and task.message:
                self._repeat(vehicle, task, now)
            if task and task.status != "failed":
                timeout = task.sent_at + ACK_TIMEOUT if task.awaiting else task.progress_at + PROGRESS_TIMEOUT
                if now >= timeout:
                    logging.warning("%s %s timed out (%s), holding route", task.serial,
                                    task.id, task.status)
                    task.status = "failed"

    def _repeat(self, vehicle, task, now):
        """Send an unacknowledged order again while it is recent, or after a reconnection."""
        last = max(task.sent_at, task.repeated_at)
        if (vehicle.connection == "ONLINE" and now >= last + RESEND_AFTER
                and (now < task.sent_at + ACK_TIMEOUT or vehicle.online_at > last)):
            task.repeated_at = now
            logging.warning("%s has not acknowledged %s, repeating it", task.serial, task.id)
            try:
                vehicle.protocol.publish(self.client, "order", task.message)
            except ConnectionError:
                task.repeated_at = last  # Try again with the next connection.

    def ready(self):
        return (len(self.robots) >= self.expected
                and all(v.state for v in self.robots.values()))

    def reservations(self):
        """Count owners, including stale robots and unacknowledged orders."""
        if self.traffic:
            return Counter({n: len(ids) for n, ids in self.traffic.claims()[0].items()})
        held = Counter()
        for v in self.robots.values():
            nodes = set()
            if v.state:
                nodes.add(v.state["lastNodeId"])
                nodes.update(n["nodeId"] for n in v.state["nodeStates"])
            if v.task:
                nodes.update(v.task.route)
            held.update(nodes)
        return held

    def protected_stops(self):
        # Keep station mouths clear of new final stops during charging demand.
        # They remain usable in transit under ordinary rolling reservations.
        return self.approaches if self.demand() else set()

    def is_low(self, vehicle):
        """Below the configured threshold, or below what this location requires."""
        e = self.energy
        need = 100 * self.dock_reserve(vehicle.state["lastNodeId"]) / e.capacity_wh
        return (vehicle.needs_charge or vehicle.soc <= e.low_pct
                or vehicle.soc <= min(need, e.resume_pct - 10))

    def slack(self, vehicle):
        """Energy left on arrival at the nearest usable dock."""
        return self.energy.spare(vehicle.soc, self.graph.nodes[vehicle.state["lastNodeId"]]
                                 .get("charger_distance", 0))

    def stranded(self, vehicle):
        """Too little energy to reach any dock. A trip that ran dry gives up its dock,
        unless the dock was already released to the robot."""
        task = vehicle.task
        if (not vehicle.state or vehicle.state["driving"] or vehicle.state["powerSupply"]["charging"]
                or not self.is_low(vehicle) or task and task.kind != "charge"):
            return False
        if not task:
            return self.slack(vehicle) < 0
        return task.base_end < len(task.route) - 1 and self.slack(vehicle) < 0

    def demand(self):
        """Robots that need, use or are leaving a dock."""
        return sum(bool(v.state) and not self.stranded(v)
                   and (self.is_low(v) or v.state["lastNodeId"] in self.stations
                        or bool(v.task and v.task.kind in ("charge", "exit")))
                   for v in self.robots.values())

    def dock_queue(self):
        """Worst wait for a dock after a mission: every other robot charges first."""
        e = self.energy
        turn = DOCK_TURNAROUND + e.resume_pct / 100 * e.capacity_wh / e.charge_wh_per_s
        wait = turn * (len(self.robots) // max(1, len(self.stations - self.unavailable)))
        # Slow chargers must not make the reserve swallow the whole battery.
        cap = e.low_pct / 100 * e.capacity_wh / e.idle_wh_per_s if e.idle_wh_per_s else wait
        return min(wait, cap)

    def dock_reserve(self, node, detour=DETOUR):
        """Energy in Wh a robot should still hold when it becomes free at a node."""
        e = self.energy
        return (detour * self.graph.nodes[node].get("charger_distance", 0) * e.move_wh_per_m
                + self.dock_queue() * e.idle_wh_per_s + e.reserve_pct * e.capacity_wh / 100)

    def mission_spare(self, percent, metres, goal):
        return self.energy.spare(percent, metres, STALE + 0.5) - self.dock_reserve(goal)

    def enough(self, vehicle, path, *, dock=False):
        if not dock and not vehicle.task:
            margin = self.energy.idle_wh_per_s * (STALE + 0.5) * 100 / self.energy.capacity_wh
            return (vehicle.soc > self.energy.low_pct + margin
                    and self.mission_spare(vehicle.soc, self.energy.length(self.graph, path), path[-1]) >= 0)
        # Holding back a robot on its way to a dock only drains it further, so
        # allow just one report interval there. The robot checks again itself.
        return self.energy.affordable(self.graph, path, vehicle.soc, dock=dock,
                                      delay=1 if dock else STALE + 0.5)

    def on_budget(self, vehicle, path):
        """A mission may use up its detour allowance, but not the rest of the dock reserve."""
        return (self.energy.spare(vehicle.soc, self.energy.length(self.graph, path), STALE + 0.5)
                >= self.dock_reserve(path[-1], detour=1))

    def choose_path(self, free, available, goal):
        """Try the next nearest start if the shortest route exceeds its budget."""
        candidates = set(available)
        short = []
        while candidates:
            try:
                _, path = nx.multi_source_dijkstra(free, sorted(candidates), goal, weight="weight")
            except (nx.NetworkXNoPath, nx.NodeNotFound):
                break
            start = path[0]
            v = available[start]
            if self.enough(v, path):
                return path
            short.append((v, path))
            candidates.remove(start)
            free = free.subgraph(set(free) - {start})
        for v, path in short:
            self.request_charge(v, path)
        return None

    def request_charge(self, vehicle, path):
        """Charge early only if the mission becomes possible afterwards."""
        home = self.graph.nodes[path[0]].get("charger_distance", 0)
        after = (self.energy.resume_pct
                 - 100 * home * self.energy.move_wh_per_m / self.energy.capacity_wh)
        if (vehicle.soc < self.energy.resume_pct - 1
                and self.mission_spare(after, self.energy.length(self.graph, path), path[-1]) >= 0):
            vehicle.needs_charge = True

    def infeasible(self, task):
        """No robot can reach the goal and still return to a dock, even once charged."""
        back = self.graph.nodes[task.destination].get("charger_distance", 0)
        if (self.mission_spare(self.energy.resume_pct, back, task.destination) >= 0
                or any(v.state and self.mission_spare(v.soc, 0, task.destination) >= 0
                       for v in self.robots.values())):
            return False
        logging.warning("Mission to %s exceeds the battery range, rejected", task.destination)
        task.status = "failed"
        return True

    def parking_spot(self, options, distances):
        """Nearest option, preferably not the goal of a waiting mission."""
        wanted = {t.destination for t in self.pending}
        return min(options, key=lambda n: (distances[n] + 15 * (n in wanted), n))

    def trip_path(self, start, vehicle, nodes, leaving, avoid=()):
        """Cheapest affordable way to a dock, or out of one, within the given nodes."""
        if leaving:
            options = nodes - self.stations - set(avoid) - self.approaches
        else:
            options = (self.stations - self.unavailable - {start}) & nodes
        # Passing an idle robot means moving it first, so prefer a short detour.
        for penalty in (15, 0) if avoid else (0,):
            distances, paths = nx.single_source_dijkstra(
                self.graph.subgraph(nodes), start,
                weight=lambda a, b, data: data["weight"] + penalty * (b in avoid))
            reachable = options.intersection(distances)
            if not reachable:
                return None
            goal = (self.parking_spot(reachable, distances) if leaving
                    else min(reachable, key=lambda n: (distances[n], n)))
            if (self.enough(vehicle, paths[goal], dock=not leaving)
                    and (leaving or self.worth_detour(vehicle, paths[goal]))):
                return paths[goal]
        return None

    def worth_detour(self, vehicle, path):
        """Spend the last energy only on the shortest way to a dock. Any longer trip needs
        a margin for traffic, because waiting for a near dock costs far less."""
        metres = self.energy.length(self.graph, path)
        return (metres <= self.graph.nodes[path[0]].get("charger_distance", 0) + 0.01
                or self.energy.spare(vehicle.soc, metres, DOCK_TURNAROUND + self.dock_queue()) >= 0)

    def clear_way(self, path, available, held, goals):
        """Move idle robots off a path that a waiting robot cannot otherwise use.
        One that is itself waiting for a dock makes a single step, if it can afford it."""
        for node in path[1:]:
            v = available.get(node) or self.queued.get(node)
            if v is None:
                continue
            queued = node not in available
            free = (set(self.graph) - set(held) - goals - self.stations) | {node}
            if queued:
                free &= {node, *self.graph.neighbors(node)}
            distances, paths = nx.single_source_dijkstra(self.graph.subgraph(free), node, weight="weight")
            options = distances.keys() - set(path) - self.approaches
            if not options:
                continue
            route = paths[self.parking_spot(options, distances)]
            if (self.energy.affordable(self.graph, route, v.soc, delay=DOCK_TURNAROUND) if queued
                    else self.enough(v, route)):
                del (self.queued if queued else available)[node]
                goals.add(route[-1])
                yield v, Task(route[-1], kind="yield"), route

    def battery_trips(self, available, held):
        """Reserve a dock before sending an order. Occupancy persists through departure."""
        goals = {v.task.destination for v in self.robots.values() if v.task and not self.stranded(v)}
        blocked = []
        self.queued = {}
        # Clear finished stations, then admit whoever is closest to being stranded.
        for start, v in sorted(list(available.items()),
                               key=lambda item: (item[0] not in self.stations, self.slack(item[1]))):
            low = self.is_low(v)
            leaving = start in self.stations and not low
            if not leaving and not low:
                continue
            del available[start]
            serial = v.protocol.serial_number
            if self.stranded(v):
                if serial not in self._stranded:
                    logging.warning("%s stranded at %s with %.1f%%, needs manual recovery",
                                    serial, start, v.soc)
                    self._stranded.add(serial)
                continue
            self._stranded.discard(serial)
            nodes = (set(self.graph) - set(held) - goals) | {start}
            path = self.trip_path(start, v, nodes, leaving)
            if not path:
                blocked.append((start, v, leaving))
                if low:
                    self.queued[start] = v
                continue
            goals.add(path[-1])
            yield v, Task(path[-1], kind="exit" if leaving else "charge"), path
        for start, v, leaving in blocked:
            idle = available.keys() | self.queued.keys() - {start}
            nodes = (set(self.graph) - (set(held) - idle) - goals) | {start}
            moved = False
            while not moved and (path := self.trip_path(start, v, nodes, leaving, avoid=idle)):
                # Where a leaving robot parks is open, so others may step there instead.
                for trip in self.clear_way(path[:-1] if leaving else path, available, held, goals):
                    moved = True
                    yield trip
                # Nobody on this way can move, so look for another one.
                nodes.discard(next((n for n in path[1:] if n in idle), path[-1]))

    def dispatch(self, now):
        self.expire(now)
        if not self.ready() or not self.client.wait_ready():
            return
        if self.traffic:
            self.traffic.dispatch(now)
            return
        owners = self.reservations()
        held = set(owners)
        available = {v.state["lastNodeId"]: v for v in self.robots.values()
                     if v.available(now) and owners[v.state["lastNodeId"]] == 1}
        for vehicle, task, path in self.battery_trips(available, held):
            self._full_order(vehicle, task, path, now)
            held.update(path)
        protected = self.protected_stops()  # Unaffected by assigning work, and costly.
        for _ in range(len(self.pending)):
            if not available:
                break
            task = self.pending.popleft()
            goal = task.destination
            if self.infeasible(task):
                continue
            if goal in held or goal in protected:
                self.pending.append(task)
                continue
            free = self.graph.subgraph((set(self.graph) - held) | available.keys())
            path = self.choose_path(free, available, goal)
            if not path:
                self.pending.append(task)
                continue
            self._full_order(available.pop(path[0]), task, path, now)
            held.update(path)

    def _full_order(self, vehicle, task, path, now):
        protocol = vehicle.protocol
        order = protocol.order(self.graph, path, task.id, "warehouse",
                               charge_id=task.id if task.kind == "charge" else None)
        task.route = path
        task.message = order
        task.queue_delay = max(0, now - task.queued_at)
        task.sent_at = now
        task.base_end = len(path) - 1
        task.serial = protocol.serial_number
        task.status = "assigned"
        task.progress_at = now
        vehicle.task = task
        if self.started is None:
            self.started = now
        try:
            if protocol.publish(self.client, "order", order).rc:
                raise ConnectionError("Order publish failed")
        except ConnectionError:
            task.status = "failed"
            logging.warning("%s publish uncertain, holding route", task.serial)

    def summary(self, now):
        counts = Counter(t.status for t in self.tasks.values())
        vehicles = list(self.robots.values())
        online = sum(v.connection == "ONLINE" for v in vehicles)
        fresh = [v for v in vehicles if v.fresh(now)]
        waiting = sum(v.waiting_since is not None and now - v.waiting_since > 1.5
                      for v in fresh)
        rate = counts["completed"] / max(0.001, now - self.started) if self.started else 0
        completed = [t for t in self.tasks.values() if t.status == "completed"]
        queued = sum(t.queue_delay for t in completed) / max(1, len(completed))
        stopped = sum(t.stopped for t in completed) / max(1, len(completed))
        traffic = (f" cycles={len(self.traffic.cycles)} parking={self.traffic.parking_moves}"
                   f" reroutes={self.traffic.reroutes} diverted={self.traffic.diversions}") if self.traffic else ""
        charging = sum(v.state["powerSupply"]["charging"] for v in fresh)
        low = sum(v.soc <= self.energy.low_pct for v in fresh)
        occupied = sum(v.state.get("lastNodeId") in self.stations for v in vehicles)
        return (f"online={online}/{len(vehicles)} fresh={len(fresh)} "
                f"available={sum(v.available(now) for v in fresh)} waiting={waiting} "
                f"pending={counts['pending']} assigned={counts['assigned']} "
                f"in_progress={counts['in progress']} completed={counts['completed']} "
                f"failed={counts['failed']} throughput={rate:.2f}/s "
                f"mean_queue={queued:.3f}s mean_stopped={stopped:.3f}s{traffic} "
                f"low={low} charging={charging} charges={self.charges} docked={occupied} "
                f"stranded={sum(self.stranded(v) for v in vehicles)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--battery-config", help="Same energy TOML as the simulator")
    parser.add_argument("--unavailable-station", action="append", default=[], metavar="DOCK",
                        help="Do not use this dock (DockL1, DockL4, DockR1, DockR4), repeatable")
    parser.add_argument("--mode", choices=["baseline", "rolling"], default="rolling")
    parser.add_argument("--mission", action="append", default=[], metavar="ID=NODE",
                        help="Directed rolling mission, repeatable")
    parser.add_argument("--expect", type=int, default=20, help="minimum robots before dispatch")
    parser.add_argument("--prefix", default="R", help="robot serial prefix")
    parser.add_argument("--tasks", type=int, help="random tasks (default 40, or 0 with --target)")
    parser.add_argument("--target", action="append", default=[], help="explicit destination, repeatable")
    parser.add_argument("--interval", type=float, default=0, help="seconds between generated tasks")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--timeout", type=float, default=0, help="optional run limit in seconds")
    args = parser.parse_args()
    remaining = args.tasks if args.tasks is not None else (0 if args.target or args.mission else 40)
    if not 1 <= args.expect <= 60 or min(remaining, args.interval, args.timeout) < 0:
        parser.error("Expected 1-60 robots and nonnegative task count and durations")
    rng = random.Random(args.seed)
    client = MQTTClient("warehouse-dispatch-" + uuid4().hex[:8],
                        [f"{ROOT}/+/connection", f"{ROOT}/+/state"], insecure_local=True)
    fleet = FleetService(client, args.expect, args.prefix, args.mode, Energy.load(args.battery_config),
                         args.unavailable_station)
    for mission in args.mission:
        serial, _, node = mission.partition("=")
        if args.mode != "rolling" or not serial or node not in fleet.graph or node in fleet.stations:
            parser.error("Use --mission ID=NODE with rolling mode and a valid node")
        fleet.enqueue(node, serial)
    for target in args.target:
        if target not in fleet.graph or target in fleet.stations:
            parser.error(f"Unknown destination {target}")
        fleet.enqueue(target)
    start = report = generate = monotonic()
    client.start()
    try:
        if not client.wait_ready(10):
            raise TimeoutError("Check local MQTT broker")
        while True:
            now = monotonic()
            if not client.wait_ready():
                for v in fleet.robots.values():
                    v.connection = "UNKNOWN"
            for _ in range(500):
                try:
                    topic, message = client.messages.get_nowait()
                except Empty:
                    break
                try:
                    fleet.receive(topic, message, now)
                except (ValidationError, ValueError) as exc:
                    logging.warning("Ignoring %s: %s", topic, str(exc).splitlines()[0])
            if remaining and fleet.ready() and now >= generate:
                choices = sorted(set(fleet.graph) - fleet.stations - fleet.protected_stops()
                                 - set(fleet.reservations())
                                 - {t.destination for t in fleet.tasks.values() if t.status != "completed"})
                count = min(len(choices), 1 if args.interval else remaining)
                for node in rng.sample(choices, count):
                    fleet.enqueue(node)
                remaining -= count
                generate = now + args.interval
            expired = args.timeout and now - start >= args.timeout
            if not expired and client.messages.empty():
                fleet.dispatch(now)
            finished = not remaining and fleet.tasks and all(
                t.status in ("completed", "failed") for t in fleet.tasks.values())
            service_busy = any((v.task and v.task.kind != "work")
                               or v.state.get("lastNodeId") in fleet.stations
                               for v in fleet.robots.values())
            done = finished and not service_busy
            if now >= report or done or expired:
                print(fleet.summary(now), f"to_generate={remaining}", flush=True)
                report = now + 1
            if expired or done:
                return int(bool(expired or any(t.status == "failed" for t in fleet.tasks.values())))
            sleep(0.05)
    except KeyboardInterrupt:
        print(fleet.summary(monotonic()))
    finally:
        client.stop()


if __name__ == "__main__":
    raise SystemExit(main())
