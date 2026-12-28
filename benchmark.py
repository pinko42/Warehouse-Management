"""Reproducible benchmarks of two kinds. Never compare their absolute figures.

sim   Simulated clock: the real robots, adapters and fleet in one process with an
      in-memory bus. No network, no waiting, fully deterministic for a given seed.
mqtt  Real time: the real mqtt_simulator.main() and fleet_service.main() in separate
      processes, talking through a Mosquitto broker over TLS.

Both use the same recorder and the same seeded task arrivals, which are fixed before
a run starts and therefore identical for baseline and rolling traffic management.
"""

import argparse
import contextlib
import csv
import json
import logging
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest.mock
from collections import Counter, deque
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from statistics import mean, quantiles
from types import SimpleNamespace
from uuid import uuid4

import fleet_service
import mqtt_client
import mqtt_simulator
import vda5050
from battery import Energy
from warehouse import create_warehouse

HERE = Path(__file__).resolve().parent
OUT = HERE / "benchmarks"
BaseFleet = fleet_service.FleetService


def arrivals(seed, rate, seconds):
    """Poisson arrivals with uniform destinations, independent of the fleet's state."""
    graph = create_warehouse()
    nodes = sorted(set(graph) - graph.graph["stations"])
    rng = random.Random(seed)
    result, at = [], rng.expovariate(rate)
    while at < seconds:
        result.append((at, rng.choice(nodes)))
        at += rng.expovariate(rate)
    return result


def initial_charge(seed, low, high, count):
    rng = random.Random(1000 + seed)
    return [rng.uniform(low, high) for _ in range(count)]


def p95(values):
    return quantiles(values, n=20)[-1] if len(values) > 1 else sum(values)


def usage(handle=None):
    """CPU seconds and private memory in MB of this process, or of a Windows handle."""
    if os.name != "nt":
        pages = int(Path("/proc/self/statm").read_text().split()[5])
        return time.process_time(), pages * os.sysconf("SC_PAGE_SIZE") / 1e6
    import ctypes
    from ctypes import wintypes as w

    class Memory(ctypes.Structure):
        _fields_ = [("cb", w.DWORD), ("faults", w.DWORD)] + [
            (name, ctypes.c_size_t) for name in (
                "peak_working_set", "working_set", "peak_paged", "paged", "peak_nonpaged",
                "nonpaged", "pagefile", "peak_pagefile", "private")]

    kernel = ctypes.WinDLL("kernel32")
    process = w.HANDLE(int(handle) if handle else -1)  # -1 is the current process.
    memory = Memory(cb=ctypes.sizeof(Memory))
    kernel.K32GetProcessMemoryInfo(process, ctypes.byref(memory), memory.cb)
    times = [w.FILETIME() for _ in range(4)]
    kernel.GetProcessTimes(process, *map(ctypes.byref, times))
    cpu = sum((t.dwHighDateTime << 32) + t.dwLowDateTime for t in times[2:]) / 1e7
    return cpu, memory.private / 1e6


class Recorder(BaseFleet):
    """The production fleet, fed from a fixed schedule and measured from the outside."""

    schedule, seconds, real = [], 60, False

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.arrivals = deque(self.schedule)
        self.offered = len(self.schedule)
        self.begin = self.last = None
        self.done, self.steps, self.ages, self.samples = [], [], [], []
        self.busy = Counter()
        self.soc = {}
        self.used = self.charged = 0
        self.min_soc = 100
        self.next_sample = 0
        # Keeps main() running while the queue is momentarily empty.
        self.hold = fleet_service.Task("N0_0", status="benchmark")
        self.tasks[self.hold.id] = self.hold

    def receive(self, topic, msg, now):
        serial, kind = topic.rsplit("/", 2)[1:]
        vehicle = self.robots.get(serial)
        task = vehicle and vehicle.task
        super().receive(topic, msg, now)
        if kind != "state" or not vehicle or vehicle.state is not msg or self.begin is None:
            return
        if self.real:
            self.ages.append(now - vehicle.last_update)
        soc = vehicle.soc
        change = soc - self.soc.get(serial, soc)
        self.soc[serial] = soc
        self.min_soc = min(self.min_soc, soc)
        if change < 0:
            self.used -= change * self.energy.capacity_wh / 100
        else:
            self.charged += change * self.energy.capacity_wh / 100
        if task and task.kind == "work" and task.status == "completed" and vehicle.task is not task:
            started = task.queued_at + task.queue_delay
            self.done.append((now - self.begin, task.queue_delay, now - started, task.stopped))

    def dispatch(self, now):
        if self.begin is None and self.ready():
            self.begin = self.last = now
        if self.begin is not None:
            at = now - self.begin
            if at >= self.seconds:
                raise KeyboardInterrupt  # main() then prints a summary and disconnects.
            while self.arrivals and self.arrivals[0][0] <= at:
                due, node = self.arrivals.popleft()
                self.enqueue(node).queued_at = self.begin + due
            self._account(now - self.last)
            self.last = now
            if self.real and at >= self.next_sample:
                self.next_sample += 1
                self._sample(now, at)
        start = time.perf_counter()
        super().dispatch(now)
        self.steps.append(time.perf_counter() - start)

    def _account(self, dt):
        for v in self.robots.values():
            state = v.state
            if state["powerSupply"]["charging"]:
                self.busy["charging"] += dt
                self.busy["dock_charging"] += dt
            elif v.task:
                self.busy["work" if v.task.kind == "work" else "trips"] += dt
            else:
                self.busy["idle"] += dt
            self.busy["driving"] += dt * state["driving"]
            self.busy["dock_occupied"] += dt * (state["lastNodeId"] in self.stations)

    def _sample(self, now, at):
        cpu, memory = usage()
        states = Counter(t.status for t in self.tasks.values())
        self.samples.append(dict(
            t=round(at, 1), completed=len(self.done), pending=len(self.pending),
            failed=states["failed"], online=sum(v.connection == "ONLINE" for v in self.robots.values()),
            fresh=sum(v.fresh(now) for v in self.robots.values()),
            charging=sum(v.state["powerSupply"]["charging"] for v in self.robots.values()),
            task_records=len(self.tasks) - 1, inbox=self.client.messages.qsize(),
            fleet_cpu_s=round(cpu, 2), fleet_mb=round(memory, 2)))

    def metrics(self):
        span = max(0.001, self.last - self.begin)
        robots, docks = span * len(self.robots), span * len(self.stations)
        _, queue, duration, stopped = zip(*self.done) if self.done else [(0,)] * 4
        states = Counter(t.status for t in self.tasks.values())
        share = {k: round(100 * self.busy[k] / robots, 1)
                 for k in ("work", "trips", "charging", "idle", "driving")}
        waiting = [self.last - t.queued_at for t in self.pending]
        traffic = self.traffic
        return dict(
            offered=self.offered, completed=len(self.done),
            throughput_per_s=round(len(self.done) / span, 3),
            queue_mean_s=round(mean(queue), 2), queue_p95_s=round(p95(queue), 2),
            duration_mean_s=round(mean(duration), 2), duration_p95_s=round(p95(duration), 2),
            stopped_mean_s=round(mean(stopped), 2),
            backlog_end=len(self.pending), oldest_wait_s=round(max(waiting, default=0), 1),
            failed=states["failed"], stranded=sum(self.stranded(v) for v in self.robots.values()),
            robot_work_pct=share["work"], robot_trips_pct=share["trips"],
            robot_charging_pct=share["charging"], robot_idle_pct=share["idle"],
            robot_driving_pct=share["driving"],
            energy_used_wh=round(self.used, 1), energy_charged_wh=round(self.charged, 1),
            wh_per_mission=round(self.used / max(1, len(self.done)), 2), charges=self.charges,
            dock_occupied_pct=round(100 * self.busy["dock_occupied"] / docks, 1),
            dock_charging_pct=round(100 * self.busy["dock_charging"] / docks, 1),
            min_soc_pct=round(self.min_soc, 1),
            parking=traffic.parking_moves if traffic else 0,
            reroutes=traffic.reroutes if traffic else 0, diverted=traffic.diversions if traffic else 0,
            dispatch_mean_ms=round(1000 * mean(self.steps), 2),
            dispatch_p95_ms=round(1000 * p95(self.steps), 2),
            dispatch_max_ms=round(1000 * max(self.steps), 1))


# --- Simulated clock ---------------------------------------------------------------------


def simulate(job):
    from test_charging_scenarios import World  # The clock and bus used by the test suite.
    violations = Counter()

    class BenchWorld(World):
        def check_safety(self):
            try:
                super().check_safety()
            except AssertionError:
                violations["safety"] += 1

    logging.disable(logging.CRITICAL)
    Recorder.schedule = arrivals(job["seed"], job["rate"], job["seconds"])
    Recorder.seconds, Recorder.real = job["seconds"], False
    fleet_service.FleetService = Recorder
    # Full schema checks are covered by the tests. Check every 40th state here.
    validate, count = vda5050.VDA5050.validate, [0]

    def sampled(self, kind, message):
        count[0] += 1
        if kind != "state" or count[0] % 40 == 0:
            validate(self, kind, message)

    case = unittest.TestCase()
    case.enterContext(unittest.mock.patch.object(vda5050.VDA5050, "validate", sampled))
    started = time.perf_counter()
    try:
        charge = initial_charge(job["seed"], job["charge_low"], job["charge_high"], job["robots"])
        world = BenchWorld(case, count=job["robots"], charge=charge, mode=job["mode"],
                           energy=Energy(capacity_wh=job["capacity_wh"]),
                           faulty=job["faulty"].split())
        world.log = deque(maxlen=0)  # The tests' message log would grow without bound.
        if job["loss_pct"]:
            rng = random.Random(job["seed"])
            for client in world.clients:
                client.publish = lossy(client.publish, rng, job["loss_pct"] / 100)
        with contextlib.suppress(KeyboardInterrupt):
            while True:
                world.step()
        return dict(clock="simulated", **job, **world.fleet.metrics(),
                    safety_violations=violations["safety"],
                    wall_s=round(time.perf_counter() - started, 1))
    finally:
        case.doCleanups()


def lossy(publish, rng, share):
    """Lose orders and states at random, as QoS 0 permits. Connection messages use QoS 1."""
    def send(topic, payload, **options):
        if not topic.endswith("/connection") and rng.random() < share:
            return SimpleNamespace(rc=0)
        return publish(topic, payload, **options)
    return send


def simulated_jobs(suite, seeds, seconds):
    base = dict(suite=suite, mode="rolling", robots=20, rate=4, charge_low=40, charge_high=100,
                capacity_wh=100, faulty="", loss_pct=0, seconds=seconds)
    variants = {
        "traffic": [dict(mode=m, robots=n, rate=r) for n in (5, 10, 20, 30, 40)
                    for r in (1, 2, 4, 8) for m in ("baseline", "rolling")],
        "battery": [dict(capacity_wh=c, rate=8) for c in (30, 40, 50, 75, 100)],
        "faults": [dict(), dict(faulty="DockL1"), dict(faulty="DockL1 DockR4"),
                   dict(faulty="DockL1 DockL4 DockR1"), dict(charge_low=10, charge_high=25),
                   dict(loss_pct=2), dict(loss_pct=10)],
    }[suite]
    return [dict(base, **v, seed=s) for v in variants for s in range(1, seeds + 1)]


def run_simulated(args):
    for suite in args.suite or ["traffic", "battery", "faults"]:
        jobs = simulated_jobs(suite, args.seeds, args.seconds)
        # Longest first, for an even load.
        jobs.sort(key=lambda j: -j["robots"])
        started = time.perf_counter()
        with ProcessPoolExecutor(args.jobs) as pool:
            rows = list(pool.map(simulate, jobs))
        rows.sort(key=lambda r: (r["robots"], r["rate"], r["capacity_wh"], r["faulty"],
                                 r["charge_low"], r["loss_pct"], r["mode"], r["seed"]))
        save(args.out / "simulated.csv", rows, suite)
        print(f"{suite}: {len(rows)} runs in {time.perf_counter() - started:.0f} s, "
              f"safety violations {sum(r['safety_violations'] for r in rows)}", flush=True)


# --- Real MQTT ---------------------------------------------------------------------------


def use_port(port):
    mqtt_client.MQTTClient.__init__.__kwdefaults__["port"] = port


def fleet_process(options):
    """fleet_service.main() with the recorder in place of the plain service."""
    use_port(options["port"])
    Recorder.schedule = arrivals(options["seed"], options["rate"], options["seconds"])
    Recorder.seconds, Recorder.real = options["seconds"], True
    created = []

    class Service(Recorder):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            created.append(self)

    fleet_service.FleetService = Service
    sys.argv = ["fleet_service.py", "--mode", options["mode"], "--expect", str(options["robots"]),
                "--prefix", options["prefix"], "--tasks", "0",
                "--timeout", str(options["seconds"] + 60)]
    if options["battery_config"]:
        sys.argv += ["--battery-config", options["battery_config"]]
    fleet_service.main()
    fleet = created[0]
    if fleet.begin is None:
        raise SystemExit("The robots never became ready")
    ages = fleet.ages or [0]
    result = fleet.metrics() | dict(telemetry_mean_ms=round(1000 * mean(ages), 1),
                                    telemetry_p95_ms=round(1000 * p95(ages), 1))
    Path(options["result"]).write_text(json.dumps([result, fleet.samples]))


def robots_process(options):
    """mqtt_simulator.main() without a visible window, plus safety checks and faults."""
    os.environ.update(SDL_VIDEODRIVER="dummy", SDL_AUDIODRIVER="dummy")
    import pygame
    use_port(options["port"])
    started = time.monotonic()
    faults = deque(sorted((float(at), *rest) for at, *rest in options["faults"]))
    samples, frames, safety = [], [], Counter()

    class Simulator(mqtt_simulator.MQTTSimulator):
        def __init__(self, count, prefix="R", **kwargs):
            super().__init__(count, options["prefix"], **kwargs)
            charge = initial_charge(options["seed"], options["charge_low"], options["charge_high"], count)
            for robot, percent in zip(self.robots, charge):
                robot.battery.wh = percent * robot.battery.model.capacity_wh / 100
            self.frame = self.next_sample = 0

        def update(self):
            super().update()
            at = time.monotonic() - started
            moving = [r for r in self.robots if r.target]
            safety["violations"] += (
                len(self.traffic.reserved_nodes) != len(self.robots) + len(moving)
                or len(self.traffic.reserved_edges) != len(moving)
                or len({r.position for r in self.robots}) != len(self.robots))
            frames.append(at - self.frame)
            self.frame = at
            while faults and faults[0][0] <= at:
                self.fail(*faults.popleft()[1:])
            if at >= self.next_sample:
                self.next_sample = at + 1
                cpu, memory = usage()
                samples.append(dict(t=round(at, 1), robots_cpu_s=round(cpu, 2), robots_mb=round(memory, 2)))

        def fail(self, kind, name, seconds=0):
            print(f"FAULT {kind} {name} {seconds}", flush=True)
            if kind == "dock":
                self.graph.nodes[name]["faulty"] = True
                for robot in self.robots:
                    if robot.current_node == name:
                        robot.battery.charging = False
                return
            client = self.adapters[int(name[1:]) - 1].client._client
            if seconds:  # Unreachable: reconnecting fails until the port is restored.
                port, client._port = client._port, 9
                threading.Timer(float(seconds), setattr, (client, "_port", port)).start()
            with contextlib.suppress(OSError, AttributeError):
                client.socket().shutdown(socket.SHUT_RDWR)

    def quit_with_parent():
        sys.stdin.read()
        pygame.event.post(pygame.event.Event(pygame.QUIT))

    mqtt_simulator.MQTTSimulator = Simulator
    threading.Thread(target=quit_with_parent, daemon=True).start()
    sys.argv = ["mqtt_simulator.py", "--count", str(options["robots"])]
    if options["battery_config"]:
        sys.argv += ["--battery-config", options["battery_config"]]
    mqtt_simulator.main()
    active = frames[60:] or [1]
    Path(options["result"]).write_text(json.dumps([dict(
        safety_violations=safety["violations"], fps=round(len(active) / sum(active), 1),
        frame_p99_ms=round(1000 * quantiles(active, n=100)[-1], 1)), samples]))


class Broker:
    """A private broker from the given executable and configuration, on another port."""

    def __init__(self, executable, config, port, folder):
        lines = [line for line in Path(config).read_text(errors="replace").splitlines()
                 if line.split()[:1] not in (["port"], ["bind_address"], ["listener"])]
        self.config = Path(folder) / "mosquitto.conf"
        self.config.write_text("\n".join([*lines, f"port {port}", "bind_address 127.0.0.1"]))
        self.executable = executable
        self.samples = []
        self.start()

    def start(self):
        self.process = subprocess.Popen([self.executable, "-c", str(self.config)],
                                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def stop(self):
        self.process.kill()
        self.process.wait()

    def sample(self, at):
        if os.name == "nt" and self.process.poll() is None:
            cpu, memory = usage(self.process._handle)
            self.samples.append(dict(t=round(at, 1), broker_cpu_s=round(cpu, 2), broker_mb=round(memory, 2)))


def measure_mqtt(job, args):
    """One run: robots and fleet in their own processes. Returns a row and its samples."""
    options = job | dict(prefix="Bench" + uuid4().hex[:6], battery_config=args.battery_config, port=8883)
    logs = args.out / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    name = f"{job['suite']}_{job['scenario']}_{job['mode']}_{job['robots']}_{job['seed']}"
    with tempfile.TemporaryDirectory() as folder, contextlib.ExitStack() as stack:
        broker = None
        if args.broker:
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
                options["port"] = probe.getsockname()[1]
            broker = Broker(args.broker, args.broker_config, options["port"], folder)
            stack.callback(broker.stop)
            time.sleep(1)
        processes = []
        for role in ("robots", "fleet"):
            options["result"] = str(Path(folder) / f"{role}.json")
            log = stack.enter_context(open(logs / f"{name}_{role}.log", "w"))
            process = subprocess.Popen(
                [sys.executable, "-u", __file__, "_" + role, json.dumps(options)],
                stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT, cwd=HERE)
            stack.callback(process.kill)
            processes.append(process)
        robots, fleet = processes
        started = time.monotonic()
        outage = [float(x) for x in job["outage"].split()]  # Start and length, repeated.
        down = False
        while fleet.poll() is None:
            at = time.monotonic() - started
            if at > job["seconds"] + 90:
                raise TimeoutError(name)
            if outage and broker and not down and at >= outage[0]:
                broker.stop()
                down = True
            if down and at >= outage[0] + outage[1]:
                broker.start()
                outage, down = outage[2:], False
            if broker:
                broker.sample(at)
            time.sleep(1 if not outage else 0.1)
        robots.stdin.close()
        robots.wait(30)
        if fleet.returncode or robots.returncode:
            raise RuntimeError(f"{name} failed, see {logs}")
        (measured, series), (robot, robot_series) = (
            json.loads((Path(folder) / f"{role}.json").read_text()) for role in ("fleet", "robots"))
        if not broker:
            clear_records(options["prefix"], job["robots"])
    row = dict(clock="real MQTT", **{k: v for k, v in job.items() if k != "faults"}, **measured, **robot)
    row["faults"] = " ".join("@".join((":".join(map(str, rest)), f"{at}s")) for at, *rest in job["faults"])
    for who, data in (("fleet", series), ("robots", robot_series),
                      ("broker", broker.samples if broker else [])):
        row |= resources(who, data)
    for i, sample in enumerate(series):  # Aligned by sample number, about one per second.
        for other in (robot_series, broker.samples if broker else []):
            if i < len(other):
                sample |= {k: v for k, v in other[i].items() if k != "t"}
    print(f"{name}: {row['completed']}/{row['offered']} missions, {row['throughput_per_s']}/s, "
          f"failed {row['failed']}, violations {row['safety_violations']}", flush=True)
    return row, [dict(run=name, **s) for s in series]


def resources(who, samples):
    """Average CPU, memory and its trend. The first third is ignored as warm-up."""
    data = samples[len(samples) // 3:]
    if len(data) < 3:
        return {f"{who}_cpu_pct": "", f"{who}_mb": "", f"{who}_mb_per_min": ""}
    times, values = [s["t"] for s in data], [s[f"{who}_mb"] for s in data]
    t, m = mean(times), mean(values)
    slope = sum((a - t) * (b - m) for a, b in zip(times, values)) / sum((a - t) ** 2 for a in times)
    cpu = (data[-1][f"{who}_cpu_s"] - data[0][f"{who}_cpu_s"]) / (times[-1] - times[0])
    return {f"{who}_cpu_pct": round(100 * cpu, 1), f"{who}_mb": round(values[-1], 1),
            f"{who}_mb_per_min": round(60 * slope, 3)}


def clear_records(prefix, count):
    """Remove this run's retained connection records from a shared broker."""
    client = mqtt_client.MQTTClient("cleanup-" + prefix, insecure_local=True)
    client.start()
    if client.wait_ready(5):
        for i in range(1, count + 1):
            topic = f"{fleet_service.ROOT}/{prefix}{i:02d}/connection"
            client.clear_retained(topic).wait_for_publish(2)
    client.stop()


def mqtt_jobs(suite, seeds, seconds):
    def job(scenario="normal", **changes):
        return dict(suite=suite, scenario=scenario, mode="rolling", robots=20, rate=4, seed=1,
                    charge_low=40, charge_high=100, seconds=seconds, outage="", faults=[]) | changes

    if suite == "endurance":
        return [job(seconds=max(300, seconds))]
    if suite == "compare":
        return [job(mode=m, robots=n, seed=s) for s in range(1, seeds + 1)
                for n in (10, 20, 40) for m in ("baseline", "rolling")]
    third = seconds / 3
    return [
        job("control"),
        job("broker-outage", outage=f"{third} 10 {2 * third} 3"),
        job("robot-disconnects", faults=[(third, "robot", f"R{i:02d}") for i in range(1, 6)]
            + [(third + 5, "robot", "R10", 15)]),
        job("dock-failures", faults=[(third, "dock", "DockL1"), (third + 10, "dock", "DockR4")]),
        job("low-battery", charge_low=10, charge_high=25),
    ]


def run_mqtt(args):
    from concurrent.futures import ThreadPoolExecutor
    for suite in args.suite or ["compare", "faults", "endurance"]:
        jobs = mqtt_jobs(suite, args.seeds, args.seconds)
        if suite == "faults" and not args.broker:
            print("Broker outage skipped: it needs --broker, never the shared service")
            jobs = [j for j in jobs if not j["outage"]]
        with ThreadPoolExecutor(args.jobs) as pool:
            results = list(pool.map(lambda j: measure_mqtt(j, args), jobs))
        save(args.out / "mqtt.csv", [row for row, _ in results], suite)
        samples = [dict(suite=suite, **s) for _, series in results for s in series]
        save(args.out / "mqtt_samples.csv", samples, suite)


def save(path, rows, suite):
    """Replace the rows of one suite and keep those of the others."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        with open(path, newline="") as f:
            rows = [r for r in csv.DictReader(f) if r["suite"] != suite] + rows
    fields = list(dict.fromkeys(k for r in rows for k in r))
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fields, restval="")
        writer.writeheader()
        writer.writerows(rows)


def main():
    if sys.argv[1:2] in (["_fleet"], ["_robots"]):
        return (fleet_process if sys.argv[1] == "_fleet" else robots_process)(json.loads(sys.argv[2]))
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    kinds = parser.add_subparsers(dest="kind", required=True)
    for kind, suites, seeds, seconds, jobs in (
            ("sim", ["traffic", "battery", "faults"], 3, 300, max(1, (os.cpu_count() or 2) * 2 // 3)),
            ("mqtt", ["compare", "faults", "endurance"], 1, 90, 2)):
        p = kinds.add_parser(kind)
        p.add_argument("--suite", action="append", choices=suites, help="default: all, repeatable")
        p.add_argument("--seeds", type=int, default=seeds, help="seeds 1 to N (default %(default)s)")
        p.add_argument("--seconds", type=float, default=seconds, help="length of a run (default %(default)s)")
        p.add_argument("--jobs", type=int, default=jobs, help="parallel runs (default %(default)s)")
        p.add_argument("--out", type=Path, default=OUT)
        if kind == "mqtt":
            p.add_argument("--battery-config", default=str(HERE / "battery.toml"))
            p.add_argument("--broker", default=shutil.which("mosquitto"),
                           help="mosquitto executable for private brokers. Without it, the "
                                "running broker on port 8883 is used")
            p.add_argument("--broker-config", help="its configuration, default: next to the executable")
    args = parser.parse_args()
    if args.kind == "mqtt" and args.broker and not args.broker_config:
        args.broker_config = str(Path(args.broker).with_name("mosquitto.conf"))
    (run_simulated if args.kind == "sim" else run_mqtt)(args)


if __name__ == "__main__":
    main()
