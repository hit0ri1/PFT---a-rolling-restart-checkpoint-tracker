# PFT - a rolling restart checkpoint tracker

Compact public Python tracker for replaying checkpoint decisions during validator rolling restarts. It ingests one planned restart sequence, the current batch position, per-batch validator health snapshots, and stop thresholds from JSON, then emits `continue_batch`, `pause_rollout`, or `rollback_batch` with explicit reason codes for quorum risk, sync loss, peer loss, or missing signal evidence.

The tracker is deterministic and replayable. It does not talk to validators or perform restart actions.

## Install

```bash
python -m pip install -e .
```

For source-only execution:

```bash
set PYTHONPATH=src
```

## JSON Contract

Schemas:

- `schemas/checkpoint_tracker_input.schema.json`
- `schemas/checkpoint_tracker_output.schema.json`

### Input

Each replay fixture contains:

- `schema_family`: `pft.rolling_restart_checkpoint_tracker_input`
- `schema_version`
- `checkpoint_id`
- `network`
- `current_batch_position`
- `planned_restart_sequence.batches[]`
  - `batch_id`
  - `validator_ids[]`
- `validator_health_snapshots.validators[]`
  - `validator_id`
  - `voting_power`
  - `online`
  - `in_sync`
  - `peer_count`
  - `expected_peer_count`
  - `signals.health_observed_at`
  - `signals.peers_observed_at`
- `stop_thresholds`
  - `min_live_voting_share`
  - `min_live_sync_share`
  - `min_peer_ratio`
  - `min_batch_peer_ratio`

### Output

Each decision JSON contains:

- `schema_family`: `pft.rolling_restart_checkpoint_tracker_output`
- `checkpoint_tracker_schema_version`
- `run_id`
- `checkpoint_id`
- `network`
- `current_batch_position`
- `current_batch`
- `next_batch`
- `verdict`
- `reason_codes`
- `metrics`
  - `projected_live_voting_share`
  - `projected_live_sync_share`
  - `projected_live_peer_ratio`
  - `current_batch_sync_share`
  - `current_batch_peer_ratio`
- `reason_text`
- `decision_order`
- `non_goal_notice`

Each JSONL log line contains:

- `logged_at`
- `run_id`
- `checkpoint_id`
- `current_batch_position`
- `current_batch_id`
- `next_batch_id`
- `verdict`
- `reason_codes`
- `projected_live_voting_share`
- `projected_live_sync_share`
- `projected_live_peer_ratio`
- `current_batch_sync_share`
- `current_batch_peer_ratio`

## Decision Rules

The tracker evaluates checkpoints in this order:

1. Require complete signals for the current batch and the next batch candidates.
2. Roll back immediately if the current batch is offline, out of sync, or has peer loss after restart.
3. If the current batch is healthy, simulate taking the next batch offline.
4. Pause the rollout if projected live voting share, live sync share, or live peer ratio would cross thresholds.
5. Continue when the current batch has recovered and the next step stays above all floors.

## CLI Usage

Evaluate one fixture:

```bash
python -m pft_rolling_restart_checkpoint_tracker.cli evaluate ^
  fixtures/replays/clean-rollout.json ^
  outputs/clean-rollout_manual_decision.json ^
  --run-id manual-001 ^
  --log-jsonl outputs/checkpoint_decisions.jsonl
```

Run the bundled fixtures twice and append all decisions to one JSONL log:

```bash
python -m pft_rolling_restart_checkpoint_tracker.cli run-demo ^
  fixtures/replays ^
  outputs ^
  outputs/checkpoint_decisions.jsonl ^
  --run-ids demo-001 demo-002
```

Installed console script:

```bash
pft-checkpoint-tracker run-demo fixtures/replays outputs outputs/checkpoint_decisions.jsonl --run-ids demo-001 demo-002
```

## Replay Fixtures

The repository includes three synthetic replay fixtures:

- `clean-rollout.json`: current batch is healthy and the next batch remains above thresholds, so the verdict is `continue_batch`
- `pause-for-risk.json`: current batch is healthy but the next batch would breach safety thresholds, so the verdict is `pause_rollout`
- `rollback-trigger.json`: the current batch has not safely rejoined, so the verdict is `rollback_batch`

## Committed Demo Artifacts

This repo includes:

- three replay fixtures under `fixtures/replays/`
- decision outputs for two sample runs under `outputs/`
- append-only JSONL logs in `outputs/checkpoint_decisions.jsonl`
- visible examples of all three verdicts: `continue_batch`, `pause_rollout`, and `rollback_batch`

## Notes

This tracker is for replayable operator review before touching the next validator. It is not a consensus client, orchestration system, or restart executor.
