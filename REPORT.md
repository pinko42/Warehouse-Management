# Engineering report: benchmarking and reliability

28 December 2026

## Summary

The prototype runs 20 robots without collisions, and it recovered from every fault
injected over real MQTT. Testing found four defects, all fixed. Rolling traffic
management is the better choice for 20 or more robots at normal load, but not for small
or heavily overloaded fleets.

**It is not yet proven for long operation.** The required 5-minute MQTT endurance test
was not run; the longest real MQTT run in this phase lasted 75 seconds.

## Status of the requirements

| Requirement | Status |
|---|---|
| Baseline vs rolling, same seeds | Done on the simulated clock. Real MQTT: 20 s trial only |
| Fleet sizes and task rates | Done, simulated: 5-40 robots, 1-8 missions/s, 120 runs |
| 5-minute real MQTT endurance | **Not run** |
| Throughput, queue, utilization, energy, docks | Done, simulated |
| CPU and memory | One 30 s real MQTT run; no long-term trend |
| Faults over real MQTT | Done once, before the final code changes |
| Small-battery failure | Main causes fixed; stranding remains at 50 Wh and below |
| Bottlenecks and memory leaks | Done, simulated |
| CSV export | Done for the runs above |
| Regression tests | 44 of 44 passed. Only the benchmark script has changed since |

## Findings

### Baseline versus rolling (simulated clock)

- **20 or more robots, normal load:** rolling is better. With 40 robots at 4 missions/s
  it completes 41 % more (3.63 against 2.57/s). With 20 robots, throughput is similar
  but the queue time is halved (4.0 against 8.3 s).
- **5-10 robots at saturation:** baseline completes 36-73 % more missions.
- **20 robots at 8 missions/s:** baseline leads by 18 %.

Part of the baseline's lead is selection. It starts only missions whose whole route is
free, which favours short ones: 17 m on average against 24 m with 5 robots. In useful
transport distance, rolling was 8 % behind with 5 robots, 11 % behind with 10 and 4 %
ahead with 20. These distances come from a separate check with 2 seeds and are not in
the CSV files. Rolling also drives detours, 24 % extra with 5 robots.

### Utilization and energy (simulated clock, rolling, 20 robots)

| Offered/s | Working | Idle | Docks occupied | Energy per mission |
|---|---|---|---|---|
| 2 | 13 % | 81 % | 9 % | 2.3 Wh |
| 4 | 30 % | 55 % | 22 % | 2.6 Wh |
| 8 | 54 % | 29 % | 35 % | 2.8 Wh |

The remaining time goes to charging and to trips to and from docks.

### Reliability

| Fault, real MQTT, 75 s, 4 missions/s offered | Missions/s | Failed |
|---|---|---|
| None | 3.75 | 0 |
| Broker stopped for 10 s | 3.70 | 0 |
| Five robots dropped, one unreachable for 15 s | 3.66 | 0 |
| Two docks fail during the run | 3.68 | 0 |
| All robots start at 10-25 % | 2.05 | 0 |

One run each, no safety violations. They predate three later changes: repeated orders
and two planning speed-ups.

On the simulated clock, losing 2 % of messages had little effect (3.79 against 3.85/s).
Losing 10 % cut throughput to 2.53/s and left about one failed mission per run. With
three of four docks failed, throughput fell to 1.84/s and robots were stranded.

### Defects found and fixed

1. **Deadlock at docks.** Low robots waiting for a dock blocked the charged robot from
   leaving it. They now step aside. This was the main cause of the small-battery failure.
2. **Energy spent on distant docks.** Robots set off with almost no margin and went flat
   in traffic, and a flat robot kept its dock reserved. Both are fixed.
3. **Lost orders.** One lost message took a robot and its route out of service for good.
   Orders are now repeated until acknowledged.
4. **Slow rolling mode under overload.** Clearing mission goals took robots away from
   work. Doing it after assignment raised throughput from 4.5 to 6.1/s in an overload
   test. This defect came from the previous development phase.

Defects 1-3 have regression tests that failed before the fix.

### Small batteries

At 50 Wh and below, overloaded runs still lose single robots. They finish a mission far
from any dock with too little margin for the wait. Changing the energy margins made no
measurable difference, so this is mainly a sizing limit. No robot was stranded at 75 Wh
or above. Earlier statements that only 30 Wh is affected were wrong.

### Bottlenecks and memory

- **Message validation** took about three quarters of the profiled time. Each state
  message is validated twice, and its order once more.
- **Planning under backlog** recalculated the same dock demand for every waiting mission.
  Fixed: 3.7 to 1.4 ms on average, with identical results.
- **Dock access** limits charging more than power does: docks were occupied 39 % of the
  time or less in the battery tests, while robots waited to reach them.
- **Memory leak:** finished missions and order IDs are never released, about 0.8 kB per
  mission. At 4 missions/s that is roughly 11 MB per hour.

## Recommendations for Version 2

1. **Run the endurance test first**, then repeat it for several hours. Repeat the fault
   tests on the final code.
2. **Discard finished missions** and keep running totals instead.
3. **Improve assignment** by weighing distance against waiting time, so that short trips
   are used without starving long ones.
4. **Schedule charging** ahead of need, with a queue per dock and waiting places away
   from the dock entrances.
5. **Validate each message once.**
6. **Save the fleet's state** so that a restart can resume missions, and allow docks to
   be reopened.
7. **Complete VDA 5050**: `cancelOrder`, `stopCharging` and the factsheet.
8. **Verify the broker's certificate** before any use beyond one computer.

## Data

- `benchmarks/simulated.csv`: 181 simulated runs
- `benchmarks/mqtt.csv`: the 30 s real MQTT run on the final code, main figures only
- `benchmarks/mqtt_faults_preliminary.csv`: the real MQTT fault runs

To run the missing endurance test (about 6 minutes):

```powershell
uv run python benchmark.py mqtt --suite endurance --broker C:\mosquitto\mosquitto.exe
```
