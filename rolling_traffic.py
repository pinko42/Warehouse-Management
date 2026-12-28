"""MQTT-side traffic planning. A claim survives until confirmed traversal."""

import logging
from collections import Counter, defaultdict
from dataclasses import replace
from itertools import pairwise

import networkx as nx

YIELD_AFTER = 2  # Seconds a mission waits before idle robots are moved aside.
GOAL_YIELD_AFTER = 10  # The same for a robot parked on a pending mission's goal.


class RollingTraffic:
    def __init__(self, fleet):
        self.fleet = fleet
        self.graph = fleet.graph
        self.wait_for = nx.DiGraph()
        self.cycles = set()
        self._reported = set()
        self.parking_moves = 0
        self.reroutes = 0
        self.diversions = 0
        self.blocked = []

    def claims(self):
        nodes, edges = defaultdict(set), defaultdict(set)
        for serial, v in self.fleet.robots.items():
            if v.state:
                path = [v.state["lastNodeId"]]
                path.extend(n["nodeId"] for n in v.state["nodeStates"] if n["released"])
                self._claim(serial, path, nodes, edges)
            if v.task:
                # Include unacknowledged extensions, even for stale/disconnected robots.
                t = v.task
                self._claim(serial, t.route[max(0, int(t.sequence // 2)):t.base_end + 1],
                            nodes, edges)
        return nodes, edges

    @staticmethod
    def _claim(serial, path, nodes, edges):
        for node in path:
            nodes[node].add(serial)
        for a, b in pairwise(path):
            edges[frozenset((a, b))].add(serial)

    def blockers(self, serial, a, b):
        return (self.nodes.get(b, set()) | self.edges.get(frozenset((a, b)), set())) - {serial}

    def detect(self):
        self.wait_for.clear()
        for serial, v in self.fleet.robots.items():
            s = v.state
            if not s or s["driving"] or not s["nodeStates"]:
                continue
            a, b = s["lastNodeId"], s["nodeStates"][0]["nodeId"]
            for owner in self.blockers(serial, a, b):
                self.wait_for.add_edge(serial, owner)
        cycles = {frozenset(group) for group in nx.strongly_connected_components(self.wait_for)
                  if len(group) > 1}
        for group in cycles - self.cycles:
            logging.warning("Wait cycle: %s", sorted(group))
        self.cycles = cycles

    def _send(self, v, task, path, release, now):
        # path starts at the previous decision point, never at a moving robot.
        start = task.base_end
        update = task.last_update + 1 if task.route else 0
        serial = v.protocol.serial_number
        if release and self.blockers(serial, path[0], path[1]):
            raise RuntimeError("Attempted conflicting release")
        if update:
            # Include every still-released step from the last confirmed node.
            remaining = task.route[int(task.sequence // 2):start] + path
            if not self.fleet.enough(v, remaining, dock=task.kind == "charge"):
                return False
        order = v.protocol.order(self.graph, path, task.id, "warehouse",
                                 charge_id=task.id if task.kind == "charge" else None,
                                 update_id=update, start_index=start, release_edges=release)
        if update:
            if task.route[start] != path[0]:
                raise RuntimeError("Invalid stitching node")
            if task.route[start:] != path:
                self.reroutes += 1
        else:
            task.queue_delay = max(0, now - task.queued_at)
            task.serial = serial
            task.status = "assigned"
            task.progress_at = now
            v.task = task
            if self.fleet.started is None:
                self.fleet.started = now
        task.accepted = (task.route, task.base_end, task.update_id) if update else None
        task.last_update = update
        task.route = task.route[:start] + path
        task.base_end = start + release
        task.update_id = update
        task.sent_at = now
        task.message = order
        task.awaiting = True
        self._claim(serial, path[:release + 1], self.nodes, self.edges)
        try:
            if v.protocol.publish(self.fleet.client, "order", order).rc:
                raise ConnectionError("Order publish failed")
        except ConnectionError:
            task.status = "failed"
            logging.warning("%s publish uncertain, holding base", serial)
        return True

    def _can_extend(self, v, now):
        t = v.task
        # A timed-out robot that still reports normally may continue once clear.
        return (t and t.status in ("in progress", "failed") and not t.awaiting and v.fresh(now)
                and now >= v.retry_at
                and v.operational()
                and v.state["orderId"] == t.id and v.state["orderUpdateId"] == t.update_id
                and t.base_end < len(t.route) - 1 and t.base_end - t.sequence // 2 < 2)

    def _park(self, group, now):
        # Prefer moving a shorter-waiting participant out of an older one's way.
        members = [self.fleet.robots[s] for s in sorted(group)]
        if any(v.task and v.task.awaiting for v in members):
            return
        goals = {v.task.destination for v in self.fleet.robots.values() if v.task}
        for v in sorted(members, key=lambda v: v.waiting_since or now, reverse=True):
            if not self._can_extend(v, now) or v.task.sequence != 2 * v.task.base_end:
                continue
            t = v.task
            here = t.route[t.base_end]
            for bay in self.graph.neighbors(here):
                if bay in self.fleet.stations or bay in goals or self.blockers(t.serial, here, bay):
                    continue
                # Leave room for the others to finish before returning.
                remaining = self.graph.subgraph(set(self.graph) - (goals - {t.destination}))
                try:
                    tail = nx.shortest_path(remaining, bay, t.destination, weight="weight")
                except (nx.NetworkXNoPath, nx.NodeNotFound):
                    continue
                if not self._send(v, t, [here] + tail, 1, now):
                    continue
                self.parking_moves += 1
                logging.info("%s yielding to %s via %s", t.serial, sorted(group), bay)
                return
        if group not in self._reported:
            logging.warning("No safe parking extension for %s; holding released routes", sorted(group))
            self._reported.add(group)

    def _extend(self, v, now):
        t = v.task
        start = t.route[t.base_end]
        ahead = t.route[int(t.sequence // 2):]
        within = (self.fleet.on_budget(v, ahead) if t.kind == "work"
                  else self.fleet.enough(v, ahead, dock=t.kind == "charge"))
        if not within and self._divert(v, now):
            return
        if t.destination in self.nodes:
            return

        prior = set(t.route[:t.base_end])
        planned = set(t.route[t.base_end + 1:])

        def cost(a, b, data):
            if self.blockers(t.serial, a, b) or b in self.nodes or (b in self.goals and b != t.destination):
                return None
            # Discount our own horizon. Discourage oscillation and unnecessary
            # changes between equally good paths through an intersection.
            congestion = self.demand[b] - int(b in planned)
            penalty = 2 * (b in prior) + 0.1 * (b not in planned)
            return data["weight"] * (1 + 0.25 * congestion + penalty)

        def shortest(a, b, data):
            return None if cost(a, b, data) is None else data["weight"]

        # Prefer avoiding congestion, then the shortest way. A longer way round must
        # fit the energy budget, otherwise wait here.
        for weight in (cost, shortest):
            try:
                path = nx.dijkstra_path(self.graph, start, t.destination, weight=weight)
            except nx.NetworkXNoPath:
                path = None
                break
            if self._within_budget(v, path):
                break
            path = None
        if not path:
            if v.waiting_since is not None and now - v.waiting_since > YIELD_AFTER:
                self.blocked.append(v)
            return
        if not self._send(v, t, path, 1, now):
            self._divert(v, now)

    def _within_budget(self, v, path):
        t = v.task
        if len(path) <= len(t.route) - t.base_end:
            return True  # Not longer than the route approved before.
        ahead = t.route[int(t.sequence // 2):t.base_end] + path
        return (self.fleet.worth_detour(v, ahead) if t.kind == "charge"
                else t.kind != "work" or self.fleet.on_budget(v, ahead))

    def _divert(self, v, now):
        """Replace the unreleased horizon with a trip to the nearest free dock."""
        t = v.task
        start = t.route[t.base_end]
        free = (set(self.graph) - self.nodes.keys() - (self.goals - {t.destination})) | {start}
        path = self.fleet.trip_path(start, v, free, leaving=False)
        if not path:
            return False
        # Same order ID: VDA 5050 lets an update change everything past the base.
        trip = replace(t, destination=path[-1], kind="charge", status="in progress", progress_at=now)
        if not self._send(v, trip, path, 1, now):
            return False
        v.task = trip
        v.needs_charge = True
        self.goals.add(trip.destination)
        self.diversions += 1
        logging.info("%s diverted to %s", t.serial, trip.destination)
        if t.kind == "work":
            self.fleet.requeue(t)
        return True

    def _assign(self, now):
        fleet = self.fleet
        available = {v.state["lastNodeId"]: v for v in fleet.robots.values()
                     if v.available(now) and len(self.nodes[v.state["lastNodeId"]]) == 1}
        active_goals = self.goals
        for v, trip, path in fleet.battery_trips(available, self.nodes):
            self._send(v, trip, path, 1, now)
            active_goals.add(trip.destination)
        for v in self.blocked:
            t = v.task
            nodes = (set(self.graph) - (self.nodes.keys() - available.keys() - fleet.queued.keys())
                     - (active_goals - {t.destination}))
            try:
                path = nx.shortest_path(self.graph.subgraph(nodes | {t.route[t.base_end]}),
                                        t.route[t.base_end], t.destination, weight="weight")
            except (nx.NetworkXNoPath, nx.NodeNotFound):
                continue
            for idle, trip, route in fleet.clear_way(path, available, self.nodes, active_goals):
                self._send(idle, trip, route, 1, now)
        # Do not park a newly assigned robot on another mission's corridor.
        # Crossing that corridor in transit remains permitted.
        corridors = {node for v in fleet.robots.values() if v.task
                     for node in v.task.route[v.task.base_end + 1:-1]}
        protected = fleet.protected_stops()  # Unaffected by assigning work, and costly.
        for _ in range(len(fleet.pending)):
            if not available:
                break
            t = fleet.pending.popleft()
            goal = t.destination
            if fleet.infeasible(t):
                continue
            if (goal in active_goals or goal in protected
                    or (not t.serial and (goal in self.nodes or goal in corridors))):
                fleet.pending.append(t)
                continue
            if t.serial:
                v = fleet.robots.get(t.serial)
                if not v or not v.available(now) or v.state["lastNodeId"] not in available:
                    fleet.pending.append(t)
                    continue
                path = nx.shortest_path(self.graph, v.state["lastNodeId"], goal, weight="weight")
                if not fleet.enough(v, path):
                    fleet.request_charge(v, path)
                    fleet.pending.append(t)
                    continue
            else:
                free = self.graph.subgraph((set(self.graph) - self.nodes.keys() - active_goals)
                                           | available.keys())
                path = fleet.choose_path(free, available, goal)
                if not path:
                    fleet.pending.append(t)
                    continue
                v = available[path[0]]
            release = int(len(path) > 1 and not self.blockers(v.protocol.serial_number,
                                                              path[0], path[1]))
            if not release and not t.serial:
                fleet.pending.append(t)
                continue
            del available[path[0]]
            active_goals.add(goal)
            corridors.update(path[1:-1])
            self._send(v, t, path, release, now)
        # Only robots left without work make way, so a backlog is not held up.
        for t in fleet.pending:
            # An idle robot parked on the goal would keep the mission waiting forever.
            owner = available.get(t.destination)
            if owner and len(available) > 1 and now - t.queued_at > GOAL_YIELD_AFTER:
                for idle, trip, route in fleet.clear_way([None, t.destination], available,
                                                         self.nodes, active_goals):
                    self._send(idle, trip, route, 1, now)

    def dispatch(self, now):
        self.nodes, self.edges = self.claims()
        self.detect()
        self._reported.intersection_update(self.cycles)
        for group in self.cycles:
            self._park(group, now)
        vehicles = self.fleet.robots.values()
        self.goals = {v.task.destination for v in vehicles if v.task and not self.fleet.stranded(v)}
        self.demand = Counter(n for v in vehicles if v.task
                              for n in v.task.route[v.task.base_end + 1:])
        # Age continuously while waiting. Each granted edge resets priority
        # after traversal. New tasks cannot leapfrog a waiting extension.
        candidates = [v for v in vehicles if self._can_extend(v, now)]
        candidates.sort(key=lambda v: (v.waiting_since or now, v.task.progress_at))
        self.blocked = []
        for v in candidates:
            self._extend(v, now)
        self._assign(now)
