# Polymarket Latency Tester

Measure public Polymarket HTTPS and market WebSocket latency from the computer that will run your bot. The tester discovers the current 5-minute BTC Up/Down market and uses public endpoints without signing in.

## Run on Ubuntu 24.04

```bash
sudo apt update
sudo apt install -y git python3-venv curl
git clone https://github.com/mikaljan/polymarket-latency-tester.git
cd polymarket-latency-tester
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python polymarket_latency.py --samples 20 --ws-events 30 --ws-seconds 8
```

## Read the results

- Cold HTTPS time to first byte uses a fresh curl process for each sample.
- Warm HTTPS timings use a reused HTTPX client after the first request.
- WebSocket timings include connection setup, time from subscription to the first book, and ping/pong round trip.
- Price event age compares the feed timestamp with the local system clock. Check clock sync with `timedatectl status` before comparing computers.

The terminal shows the sample count, median, and p95. The JSON report is saved under `runs/polymarket-latency/`. These timings measure public data access. Measuring authenticated order execution requires a separate benchmark.

Run the local tests with `.venv/bin/python -m unittest test_polymarket_latency`.
