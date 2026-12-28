"""Shared static energy model. Distances are metres and simulation time is seconds."""

from dataclasses import dataclass
from itertools import pairwise
from math import dist, isfinite
import tomllib


@dataclass(frozen=True)
class Energy:
    capacity_wh: float = 100
    move_wh_per_m: float = 0.25
    idle_wh_per_s: float = 0.02
    charge_wh_per_s: float = 12
    low_pct: float = 25
    resume_pct: float = 85
    reserve_pct: float = 3

    def __post_init__(self):
        if (not all(isfinite(x) for x in vars(self).values())
                or min(self.capacity_wh, self.charge_wh_per_s) <= 0
                or min(self.move_wh_per_m, self.idle_wh_per_s) < 0
                or not 0 <= self.reserve_pct < self.low_pct < self.resume_pct <= 100):
            raise ValueError("Invalid energy rates, capacity or thresholds")

    @classmethod
    def load(cls, path):
        if not path:
            return cls()
        with open(path, "rb") as config:
            return cls(**tomllib.load(config))

    @staticmethod
    def length(graph, route, position=None):
        # The first leg may already be partially traversed during an update.
        coords = [graph.nodes[n]["pos"] for n in route]
        if position is not None:
            coords[0] = position
        return sum(dist(a, b) for a, b in pairwise(coords))

    def affordable(self, graph, route, percent, *, dock=False, position=None, delay=0):
        metres = self.length(graph, route, position)
        if not dock:
            metres += graph.nodes[route[-1]].get("charger_distance", 0)
            percent -= self.reserve_pct
        return self.spare(percent, metres, delay) >= 0

    def spare(self, percent, metres, delay=0):
        """Energy in Wh left after travelling and idling, negative if impossible."""
        return (self.capacity_wh * percent / 100 - metres * self.move_wh_per_m
                - delay * self.idle_wh_per_s)


class Battery:
    def __init__(self, model, initial_pct):
        if not 0 <= initial_pct <= 100:
            raise ValueError("Initial battery must be between 0 and 100 percent")
        self.model = model
        self.wh = initial_pct * model.capacity_wh / 100
        self.charging = False

    @property
    def percent(self):
        return min(100, 100 * self.wh / self.model.capacity_wh)

    def idle(self, seconds):
        if self.charging:
            limit = self.model.resume_pct * self.model.capacity_wh / 100
            self.wh = min(limit, self.wh + seconds * self.model.charge_wh_per_s)
            self.charging = self.wh < limit
        else:
            self.wh = max(0, self.wh - seconds * self.model.idle_wh_per_s)
