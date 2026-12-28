"""Navigation subset of https://github.com/VDA5050/VDA5050/tree/3.0.1

schemas/3.0.1 contains unmodified files from that tag's json_schemas directory.
"""

import json
import re
from datetime import UTC, datetime
from pathlib import Path

import networkx as nx
from jsonschema import Draft202012Validator

from mqtt_client import MQTTClient

VERSION = "3.0.1"
LOW_ENERGY = "INSUFFICIENT_BATTERY"  # Vendor value, errorType is an extensible enum.
_SCHEMA_DIR = Path(__file__).parent / "schemas" / VERSION
_VALIDATORS = {
    kind: Draft202012Validator(json.loads((_SCHEMA_DIR / f"{kind}.schema").read_bytes()))
    for kind in ("order", "state", "connection")
}


class VDA5050:
    """One sender's counters for one robot. Use separate instances at each end."""

    def __init__(self, manufacturer: str, serial_number: str):
        if not manufacturer or re.search(r"[/+#$\x00]", manufacturer):
            raise ValueError("Invalid manufacturer topic level")
        if not re.fullmatch(r"[A-Za-z0-9_.:-]+", serial_number):
            raise ValueError("Invalid robot serial number")
        self.manufacturer = manufacturer
        self.serial_number = serial_number
        self._ids = dict.fromkeys(_VALIDATORS, 0)

    def topic(self, kind: str) -> str:
        if kind not in _VALIDATORS:
            raise ValueError(f"Unsupported topic: {kind}")
        return f"vda5050/v3/{self.manufacturer}/{self.serial_number}/{kind}"

    def validate(self, kind, message):
        _VALIDATORS[kind].validate(message)
        if (message["version"], message["manufacturer"], message["serialNumber"]) != (
            VERSION, self.manufacturer, self.serial_number
        ):
            raise ValueError("Unexpected version or robot identity")
        datetime.strptime(message["timestamp"], "%Y-%m-%dT%H:%M:%S.%fZ")

    def _message(self, kind, **fields):
        message = {
            "headerId": self._ids[kind],
            "timestamp": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "version": VERSION,
            "manufacturer": self.manufacturer,
            "serialNumber": self.serial_number,
            **fields,
        }
        self.validate(kind, message)
        self._ids[kind] = (self._ids[kind] + 1) % (2**32)
        return message

    def connection(self, status):
        return self._message("connection", connectionState=status)

    def order(self, graph: nx.Graph, route, order_id: str, map_id: str, *,
              update_id=0, start_index=0, release_edges=None, charge_id=None):
        """Send the route from the stitching node, including any unreleased suffix."""
        if update_id < 0 or start_index < 0 or (not update_id and start_index):
            raise ValueError("Invalid update or initial sequence")
        nodes, edges = self.route_elements(graph, route, map_id, start_index, release_edges)
        if charge_id:
            if not graph.nodes[nodes[-1]["nodeId"]].get("charger"):
                raise ValueError("Charging requires a station")
            nodes[-1]["actions"] = [self.charge_action(charge_id)]
        return self._message("order", orderId=order_id, orderUpdateId=update_id,
                             nodes=nodes, edges=edges)

    @staticmethod
    def charge_action(action_id):
        return {"actionType": "startCharging", "actionId": action_id, "blockingType": "HARD"}

    @staticmethod
    def route_elements(graph, route, map_id, start_index=0, release_edges=None):
        nodes, edges = [], []
        for i, key in enumerate(route):
            released = release_edges is None or i <= release_edges
            seq = 2 * (start_index + i)
            x, y = graph.nodes[key]["pos"]
            nodes.append({
                "nodeId": str(key), "sequenceId": seq, "released": released,
                "nodePosition": {"x": x, "y": y, "mapId": map_id},
                "actions": [],
            })
            if i:
                if not graph.has_edge(previous, key):
                    raise ValueError(f"No edge from {previous} to {key}")
                edges.append({
                    "edgeId": f"{previous}->{key}", "sequenceId": seq - 1,
                    "released": released, "actions": [],
                })
            previous = key
        if not nodes:
            raise ValueError("An order needs at least one node")
        if release_edges is not None and not 0 <= release_edges <= len(edges):
            raise ValueError("Invalid base length")
        return nodes, edges

    def state(self, order, *, node_index=0, driving=False, charge=100,
              position=None, idle_node="", charging=False, charge_failed=False, errors=()):
        """Report remaining navigation work, or the initial idle state."""
        if order is None:
            nodes, edges = [], []
            last_id, sequence = idle_node, 0
        else:
            self.validate("order", order)
            nodes, edges = order["nodes"], order["edges"]
            if not 0 <= node_index < len(nodes) or len(edges) != len(nodes) - 1:
                raise ValueError("Invalid route or node index")
            last_id = nodes[node_index]["nodeId"]
            sequence = nodes[node_index]["sequenceId"]
        # startCharging is FINISHED once charging has started, not when it ends.
        status = "WAITING"
        if nodes and node_index == len(nodes) - 1:
            status = "FAILED" if charge_failed else "FINISHED"
        actions = [{"actionId": a["actionId"], "actionType": "startCharging", "actionStatus": status}
                   for a in (nodes[-1]["actions"] if nodes else ()) if a["actionType"] == "startCharging"]
        extra = {}
        if position is not None:
            extra["mobileRobotPosition"] = position
        if nodes and not nodes[-1]["released"]:
            extra["newBaseRequest"] = not nodes[min(node_index + 2, len(nodes)-1)]["released"]
        return self._message(
            "state", orderId=order["orderId"] if order else "",
            orderUpdateId=order["orderUpdateId"] if order else 0,
            lastNodeId=last_id, lastNodeSequenceId=sequence,
            nodeStates=[
                {k: node[k] for k in ("nodeId", "sequenceId", "released")}
                for node in nodes[node_index + 1:]
            ],
            edgeStates=[
                {k: edge[k] for k in ("edgeId", "sequenceId", "released")}
                for edge in edges[node_index:]
            ],
            driving=driving, operatingMode="AUTOMATIC",
            actionStates=actions, instantActionStates=[], errors=list(errors),
            powerSupply={"stateOfCharge": charge, "charging": charging},
            safetyState={"activeEmergencyStop": "NONE", "fieldViolation": False},
            **extra,
        )

    @staticmethod
    def error(kind, description, level="WARNING", **references):
        return {"errorType": kind, "errorLevel": level, "errorDescription": description,
                "errorReferences": [{"referenceKey": k, "referenceValue": str(v)}
                                    for k, v in references.items()]}

    def publish(self, client: MQTTClient, kind, message):
        self.validate(kind, message)
        retained = kind == "connection"
        return client.publish(self.topic(kind), message, qos=1 if retained else 0,
                              retain=retained)
