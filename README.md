# `raira` — Predictive Autoscaling Under Strict Deadlines and Cold-Start Delays

`raira` is a seeded discrete-event queueing simulator written in Rust (`v1.99.1`) that evaluates whether lightweight online machine learning can allocate server capacity for latency-critical payment workloads better than classical reactive and time-series autoscalers.

## Overview

Payment backends face a sharp tension between infrastructure cost and tail latency: transactions that miss a strict **1.0-second deadline** fail, while idle workers burn compute budget. Predictive autoscaling attempts to forecast demand surges early enough to absorb worker initialization ("cold-start") delays.

`raira` tests seven autoscaling policies across synthetic non-stationary traffic patterns and cold-start delays ranging from **5 s to 120 s**, using a strictly isolated practice/test seed split (`1..=5` for tuning, `101..=120` for evaluation).

## Architecture & Simulator Design

Instead of wall-clock sleeps, `raira` advances a simulated microsecond clock via a `BinaryHeap<Reverse<(u64, Event)>>` event loop, making experiments deterministic and fast across parallel threads.

* **`src/main.rs` — Discrete-Event Engine & Evaluation Harness:**
  * Models a shared FIFO queue (capacity `100`) feeding `1..=10` workers (`50 req/s` base service rate per worker).
  * Enforces **deadline-aware early rejection**: incoming requests whose estimated queue + service time exceeds `1.0 s` are rejected immediately rather than wasting compute on inevitable timeouts.
  * Runs a **5-second control loop** (`CONTROL_INTERVAL`) with a shared safety guard: immediate scale-up, dampened scale-down (`DOWN_PATIENCE = 3` calm ticks), and graceful draining of busy workers.
  * Verifies request conservation invariants on every run (`arrived == on_time + late + rejected_early + rejected_full + waiting + in_service`).
* **`src/traffic.rs` — Non-Stationary Workload Generator:**
  * Generates inhomogeneous Poisson arrivals via Lewis's thinning algorithm across `Steady`, `Wave`, `Spike`, `SlowProvider`, `Recurring`, `BigRush`, and `BigSpike` regimes.
* **`src/workers.rs` — Worker Lifecycle State Machine:**
  * Tracks `Starting` (consuming worker-seconds without serving), `Idle`, `Busy`, `Draining`, and `Off` states.
* **`src/scalers.rs` — Autoscaling Policies (`Scaler` Trait):**
  * **`Fixed(n)`:** Constant worker allocation.
  * **`Threshold`:** Utilization/queue reactive scaling with scale-up cooldown.
  * **`MovingAvg`:** Rolling-window mean arrival rate forecast.
  * **`SeasonalNaive`:** Persistence forecast from one seasonal cycle ago.
  * **`Holt`:** Double exponential smoothing (level + linear trend).
  * **`HoltWinters`:** Additive triple exponential smoothing (level + trend + seasonal cycle).
  * **`Learned` (Online RLS):** Recursive Least Squares linear forecaster updated incrementally every 5 s tick, combining autoregressive lags with Fourier clock features (`sin`/`cos` harmonics across candidate periods `60 s, 120 s, 300 s`).

## Queueing Theory Validation

Before running non-stationary experiments, the core discrete-event engine was verified against analytical queueing formulas:

| Model | Metric | Analytical Theory | `raira` Simulated |
| :--- | :--- | :---: | :---: |
| **$M/M/1/N$** (Single server, finite queue) | Rejection Rate | `1.45%` | `1.37%` |
| **$M/M/1/N$** (Single server, finite queue) | Mean Latency | `82.3 ms` | `81.1 ms` |
| **$M/M/c$** ($c = 2$ workers) | Mean Latency | `23.8 ms` | `23.9 ms` |

## Key Experimental Findings

All policies were tuned on practice seeds `1..=5` (lexicographic objective: minimize cost subject to $\le 1.0\%$ missed deadlines; otherwise minimize miss rate) and evaluated on 20 held-out test seeds `101..=120`:

1. **Fourier Clock Features Unlock Online Learning (Ablation Finding):**
   * A pure lag-based RLS model suffered a long warmup penalty (`lags + horizon + warmup` up to `450 s`) and lacked phase awareness, losing to `HoltWinters` on periodic bursts.
   * Adding Fourier periodic basis functions (`now_secs`) reduced required lag history to `3–12` ticks and enabled `Learned` to **beat `HoltWinters` on `Recurring | 5 s` by 17.4% lower cost** (`2489` vs. `3012` worker-seconds, `20/20` seeds) while meeting the $\le 1.0\%$ miss SLO (`0.90%` misses).
   * On `BigRush`, `Learned` outperformed all other dynamic scalers on miss rate at `5 s` (`3.27%`), `30 s` (`10.76%`), and `120 s` (`27.49%`) cold-start delays.
2. **Smooth Waves (`Wave`):**
   * At `60 s` startup delay, `Learned` (`0.98%` misses, cost `3508`) was the **only** dynamic method to satisfy the $\le 1.0\%$ SLO, beating `Fixed(2)` (`3600`) on cost in `19/20` test seeds.
3. **Physical Cold-Start Limits (`BigSpike` & Slow Boots):**
   * When an unannounced $17.5\times$ flash crowd (`BigSpike`) arrives and workers take $\ge 30\text{ s}$ to initialize, **every dynamic policy fails** (`42.96%–44.35%` misses) because the surge expires before new workers boot. Only static peak provisioning (`Fixed(7)`, `0.53%` misses) preserves the deadline SLO.

## Running the Project

```bash
# Run unit tests (including standalone forecast accuracy check)
cargo test -- --nocapture

# Run the full frozen benchmark across all 7 scaler families and 16 test cases
cargo run --release

```
