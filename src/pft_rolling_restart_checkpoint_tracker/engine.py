from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


REASON_TEXT = {
    "CURRENT_BATCH_HEALTHY": "The current batch has recovered and remains above the batch health thresholds.",
    "NO_NEXT_BATCH": "No later batch remains in the restart sequence.",
    "QUORUM_RISK": "Taking the next batch offline would reduce live voting share below the configured floor.",
    "SYNC_LOSS": "The current batch or the projected live set would fall below the configured sync floor.",
    "PEER_LOSS": "The current batch or the projected live set would fall below the configured peer floor.",
    "MISSING_SIGNAL": "Required health evidence is missing for at least one validator relevant to the checkpoint decision.",
}

REQUIRED_FIELDS = ("online", "in_sync", "peer_count", "expected_peer_count", "voting_power")
REQUIRED_SIGNAL_FIELDS = ("health_observed_at", "peers_observed_at")


def utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def load_json(path: str | Path) -> dict[str, Any]:
    with Path(path).open("r", encoding="utf-8") as handle:
        return json.load(handle)


def write_json(path: str | Path, payload: dict[str, Any] | list[Any]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, sort_keys=True)
        handle.write("\n")


def append_jsonl(path: str | Path, payload: dict[str, Any] | list[dict[str, Any]]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    rows = payload if isinstance(payload, list) else [payload]
    with target.open("a", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, sort_keys=True) + "\n")


@dataclass(frozen=True)
class ValidatorSnapshot:
    validator_id: str
    voting_power: float
    online: bool
    in_sync: bool
    peer_count: int
    expected_peer_count: int
    signals: dict[str, Any]

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> "ValidatorSnapshot":
        return cls(
            validator_id=payload["validator_id"],
            voting_power=float(payload["voting_power"]),
            online=bool(payload["online"]),
            in_sync=bool(payload["in_sync"]),
            peer_count=int(payload["peer_count"]),
            expected_peer_count=int(payload["expected_peer_count"]),
            signals=dict(payload.get("signals", {})),
        )

    @property
    def peer_ratio(self) -> float:
        if self.expected_peer_count <= 0:
            return 0.0
        return self.peer_count / self.expected_peer_count


class CheckpointTracker:
    """Deterministic checkpoint verdict engine for rolling restart rollouts."""

    def evaluate(self, payload: dict[str, Any], *, run_id: str, source_path: str | None = None) -> dict[str, Any]:
        batches = payload["planned_restart_sequence"]["batches"]
        current_position = int(payload["current_batch_position"])
        current_batch = batches[current_position]
        next_batch = batches[current_position + 1] if current_position + 1 < len(batches) else None
        snapshots = {
            item["validator_id"]: ValidatorSnapshot.from_payload(item)
            for item in payload["validator_health_snapshots"]["validators"]
        }
        thresholds = payload["stop_thresholds"]

        relevant_ids = list(current_batch["validator_ids"])
        if next_batch:
            relevant_ids.extend(next_batch["validator_ids"])
        missing_ids = self._missing_signal_ids(relevant_ids, snapshots)
        if missing_ids:
            return self._build_result(
                payload=payload,
                run_id=run_id,
                source_path=source_path,
                current_batch=current_batch,
                next_batch=next_batch,
                verdict="pause_rollout",
                reason_codes=["MISSING_SIGNAL"],
                metrics=self._compute_metrics(current_batch, next_batch, snapshots),
                note={"missing_signal_validator_ids": missing_ids},
            )

        current_metrics = self._current_batch_health(current_batch, snapshots)
        if current_metrics["batch_sync_share"] < 1.0:
            return self._build_result(
                payload=payload,
                run_id=run_id,
                source_path=source_path,
                current_batch=current_batch,
                next_batch=next_batch,
                verdict="rollback_batch",
                reason_codes=["SYNC_LOSS"],
                metrics=self._compute_metrics(current_batch, next_batch, snapshots),
            )
        if current_metrics["batch_peer_ratio"] < thresholds["min_batch_peer_ratio"]:
            return self._build_result(
                payload=payload,
                run_id=run_id,
                source_path=source_path,
                current_batch=current_batch,
                next_batch=next_batch,
                verdict="rollback_batch",
                reason_codes=["PEER_LOSS"],
                metrics=self._compute_metrics(current_batch, next_batch, snapshots),
            )

        if not next_batch:
            return self._build_result(
                payload=payload,
                run_id=run_id,
                source_path=source_path,
                current_batch=current_batch,
                next_batch=None,
                verdict="continue_batch",
                reason_codes=["CURRENT_BATCH_HEALTHY", "NO_NEXT_BATCH"],
                metrics=self._compute_metrics(current_batch, None, snapshots),
            )

        projected = self._project_next_batch(next_batch, snapshots)
        reason_codes = []
        if projected["live_voting_share"] < thresholds["min_live_voting_share"]:
            reason_codes.append("QUORUM_RISK")
        if projected["live_sync_share"] < thresholds["min_live_sync_share"]:
            reason_codes.append("SYNC_LOSS")
        if projected["live_peer_ratio"] < thresholds["min_peer_ratio"]:
            reason_codes.append("PEER_LOSS")

        if reason_codes:
            return self._build_result(
                payload=payload,
                run_id=run_id,
                source_path=source_path,
                current_batch=current_batch,
                next_batch=next_batch,
                verdict="pause_rollout",
                reason_codes=reason_codes,
                metrics=self._compute_metrics(current_batch, next_batch, snapshots),
            )

        return self._build_result(
            payload=payload,
            run_id=run_id,
            source_path=source_path,
            current_batch=current_batch,
            next_batch=next_batch,
            verdict="continue_batch",
            reason_codes=["CURRENT_BATCH_HEALTHY"],
            metrics=self._compute_metrics(current_batch, next_batch, snapshots),
        )

    def _missing_signal_ids(
        self,
        validator_ids: list[str],
        snapshots: dict[str, ValidatorSnapshot],
    ) -> list[str]:
        missing = []
        for validator_id in validator_ids:
            snapshot = snapshots.get(validator_id)
            if snapshot is None:
                missing.append(validator_id)
                continue
            if any(getattr(snapshot, field, None) is None for field in REQUIRED_FIELDS):
                missing.append(validator_id)
                continue
            if any(snapshot.signals.get(field) in (None, "") for field in REQUIRED_SIGNAL_FIELDS):
                missing.append(validator_id)
        return sorted(set(missing))

    def _current_batch_health(
        self,
        batch: dict[str, Any],
        snapshots: dict[str, ValidatorSnapshot],
    ) -> dict[str, float]:
        validators = [snapshots[validator_id] for validator_id in batch["validator_ids"]]
        sync_count = sum(1 for item in validators if item.online and item.in_sync)
        peer_ratio = min((item.peer_ratio for item in validators), default=0.0)
        return {
            "batch_sync_share": sync_count / len(validators) if validators else 1.0,
            "batch_peer_ratio": peer_ratio,
        }

    def _project_next_batch(
        self,
        batch: dict[str, Any],
        snapshots: dict[str, ValidatorSnapshot],
    ) -> dict[str, float]:
        next_ids = set(batch["validator_ids"])
        live_validators = [snapshot for validator_id, snapshot in snapshots.items() if validator_id not in next_ids]
        total_voting = sum(item.voting_power for item in snapshots.values())
        live_voting = sum(item.voting_power for item in live_validators if item.online)
        live_sync = sum(1 for item in live_validators if item.online and item.in_sync)
        live_online = sum(1 for item in live_validators if item.online)
        peer_ratio = min((item.peer_ratio for item in live_validators if item.online), default=0.0)
        return {
            "live_voting_share": live_voting / total_voting if total_voting else 0.0,
            "live_sync_share": live_sync / live_online if live_online else 0.0,
            "live_peer_ratio": peer_ratio,
        }

    def _compute_metrics(
        self,
        current_batch: dict[str, Any],
        next_batch: dict[str, Any] | None,
        snapshots: dict[str, ValidatorSnapshot],
    ) -> dict[str, float | None]:
        current_metrics = self._current_batch_health(current_batch, snapshots)
        projected = self._project_next_batch(next_batch, snapshots) if next_batch else None
        return {
            "current_batch_sync_share": round(current_metrics["batch_sync_share"], 4),
            "current_batch_peer_ratio": round(current_metrics["batch_peer_ratio"], 4),
            "projected_live_voting_share": round(projected["live_voting_share"], 4) if projected else None,
            "projected_live_sync_share": round(projected["live_sync_share"], 4) if projected else None,
            "projected_live_peer_ratio": round(projected["live_peer_ratio"], 4) if projected else None,
        }

    def _build_result(
        self,
        *,
        payload: dict[str, Any],
        run_id: str,
        source_path: str | None,
        current_batch: dict[str, Any],
        next_batch: dict[str, Any] | None,
        verdict: str,
        reason_codes: list[str],
        metrics: dict[str, float | None],
        note: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        result = {
            "checkpoint_tracker_schema_version": "1.0.0",
            "schema_family": "pft.rolling_restart_checkpoint_tracker_output",
            "run_id": run_id,
            "generated_at": utc_now(),
            "source_path": source_path,
            "checkpoint_id": payload["checkpoint_id"],
            "network": payload["network"],
            "current_batch_position": payload["current_batch_position"],
            "current_batch": current_batch,
            "next_batch": next_batch,
            "verdict": verdict,
            "reason_codes": reason_codes,
            "metrics": metrics,
            "reason_text": {code: REASON_TEXT[code] for code in reason_codes},
            "decision_order": [
                "require complete signals for current and next batch validators",
                "rollback if the current batch has sync loss or peer loss after restart",
                "simulate taking the next batch offline",
                "pause if projected quorum, sync, or peer thresholds would be crossed",
                "continue when the current batch is healthy and the next step stays above all floors",
            ],
            "non_goal_notice": "This tracker emits replayable checkpoint verdicts only. It does not restart validators or modify network state.",
        }
        if note:
            result["note"] = note
        return result


def build_log_record(result: dict[str, Any]) -> dict[str, Any]:
    return {
        "logged_at": result["generated_at"],
        "run_id": result["run_id"],
        "checkpoint_id": result["checkpoint_id"],
        "current_batch_position": result["current_batch_position"],
        "current_batch_id": result["current_batch"]["batch_id"],
        "next_batch_id": result["next_batch"]["batch_id"] if result["next_batch"] else None,
        "verdict": result["verdict"],
        "reason_codes": result["reason_codes"],
        "projected_live_voting_share": result["metrics"]["projected_live_voting_share"],
        "projected_live_sync_share": result["metrics"]["projected_live_sync_share"],
        "projected_live_peer_ratio": result["metrics"]["projected_live_peer_ratio"],
        "current_batch_sync_share": result["metrics"]["current_batch_sync_share"],
        "current_batch_peer_ratio": result["metrics"]["current_batch_peer_ratio"],
    }
