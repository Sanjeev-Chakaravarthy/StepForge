# Level 1 Experiment: Multi-Trial `SIGKILL` Crash Recovery & Lease TTL Sweep

Evaluates StepForge's lease/heartbeat invariants, `LeaseReaper` recovery latency, false-positive reclamation rate, dead-letter exhaustion, and step-level checkpoint boundaries across a 3×3 parameter matrix.

## Parameter Matrix

| Parameter | Values |
|---|---|
| **Lease TTL** (`leaseTtlMs`) | `2000ms` (`500ms` HB, `250ms` reaper), `5000ms` (`1000ms` HB, `500ms` reaper), `15000ms` (`3000ms` HB, `1000ms` reaper) |
| **Worker `SIGKILL` Crash Rate** | `0%`, `10%`, `25%` (OS `process.kill(pid, 'SIGKILL')` injected mid-Step 2 before checkpoint commit) |
| **Trials per Cell** | `5` independent trials (`45` measured trials total after warm-up, `10` runs/trial, `2` concurrent child worker OS processes) |

## Metrics Captured

- **Completion Latency**: `mean`, `stddev`, `p50`, `p95`, `p99` (`updated_at - created_at` for completed runs).
- **Lease Reclamation Delay**: `mean`, `stddev`, `p50`, `p95` (time from OS `SIGKILL` event to `LeaseReaper` reclaiming the run).
- **False-Positive Reclamations vs. Genuine Crash Recoveries**: Verifies whether `heartbeatIntervalMs < leaseTtlMs` prevents premature reclamation on healthy workers (including runs whose work duration exceeds `2s` TTL).
- **Dead-Letter Rate**: Fraction of runs hitting `max_attempts = 3` under repeated crashes.
- **Side-Effect Boundary Audit**:
  - `post_checkpoint_duplicates`: Extra executions of `step-1-pre` after its checkpoint commits (expected `0`).
  - `pre_checkpoint_reexecutions`: Extra executions of `step-2-work`'s uncheckpointed prefix when killed via `SIGKILL` mid-step (demonstrating the honest at-least-once pre-commit boundary).

## How to Run

```bash
npx tsx experiments/level1-lease-recovery/run.ts
```

Results (JSON with full trial records + hardware/OS/DB/Redis metadata, plus CSV summary table) are written to `experiments/level1-lease-recovery/results/`.
