# Warehouse Management

Simulated warehouse robots controlled by a fleet service over MQTT, using
[VDA 5050](https://github.com/VDA5050/VDA5050) v3.0.1 messages.

- Live Pygame view of up to 60 robots
- Collision avoidance and deadlock recovery
- Battery simulation with automatic charging

![alt text](image.png)

## Installation

You need Python 3.12+, [uv](https://docs.astral.sh/uv/) and
[Mosquitto](https://mosquitto.org/download/).

1. Open a terminal in the project folder and install the packages:

   ```powershell
   uv sync
   ```

2. Create a `certs/` folder with your own MQTT client certificates:

   ```
   certs/ca-root.pem
   certs/client-certificate.pem
   certs/client-private.pem
   ```

3. Set up Mosquitto with TLS on port `8883`, then start it. Example `mosquitto.conf`:

   ```
   port 8883
   cafile   C:\path\to\ca.crt
   certfile C:\path\to\server.crt
   keyfile  C:\path\to\server.key
   require_certificate true
   ```

   `cafile` must be the CA that signed your client certificate.

## Run

Use two terminals:

```powershell
# 1. Robots and display
uv run python mqtt_simulator.py --count 20 --battery-config battery.toml

# 2. Fleet service
uv run python fleet_service.py --battery-config battery.toml --tasks 400 --interval 0.25
```

Close the window to stop the robots. Press `Ctrl+C` to stop the fleet service.

No broker? `uv run python main.py` runs a simpler demo without MQTT or charging.

## Options

| Option | Use with | Effect |
|---|---|---|
| `--initial-charge 30` | simulator | Start with low batteries |
| `--faulty-station DockL1` | simulator | Simulate a broken dock |
| `--mode baseline` | fleet | Reserve whole routes instead of step by step |
| `--expect 10` | fleet | Number of robots; match `--count` |

Battery size, consumption and charging levels are in `battery.toml`. Use the same file
for both programs. Add `--help` to either command to see every option.

## How it works

```
Robots + display  <--- orders ----  Mosquitto  <--- orders ----  Fleet service
mqtt_simulator.py  --- status --->   (MQTT)     --- status --->  fleet_service.py
```

The fleet service assigns missions, plans routes and sends robots to charge. The two
programs communicate only through MQTT.

## Tests and benchmarks

```powershell
uv run python -m unittest -v                          # all tests, needs Mosquitto
uv run python -m unittest -v test_charging_scenarios  # no broker needed
uv run python benchmark.py sim                        # simulated benchmarks
```

With 20 robots and 4 missions offered per second, the fleet completed 3.85 per second
on a simulated clock and 3.4 per second in a 30-second run over real MQTT, with no
collisions. See [REPORT.md](REPORT.md) for all results.

## Known limitations

- Prototype: the longest real MQTT run in the benchmarks was 75 seconds.
- Batteries of 50 Wh or less can leave robots stranded under heavy load.
- Memory use grows slowly, by about 0.8 kB per mission.
- Restarting the fleet service loses missions in progress.
- Only part of VDA 5050 is supported, for example no order cancellation.
- For local use only: the broker's certificate is not verified.
