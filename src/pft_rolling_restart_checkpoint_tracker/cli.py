from __future__ import annotations

import argparse
from pathlib import Path

from .engine import CheckpointTracker, append_jsonl, build_log_record, load_json, write_json


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Rolling restart checkpoint tracker")
    subparsers = parser.add_subparsers(dest="command", required=True)

    evaluate_parser = subparsers.add_parser("evaluate", help="Evaluate one checkpoint fixture")
    evaluate_parser.add_argument("input_path")
    evaluate_parser.add_argument("output_path")
    evaluate_parser.add_argument("--run-id", required=True)
    evaluate_parser.add_argument("--log-jsonl", required=True)

    demo_parser = subparsers.add_parser("run-demo", help="Run all fixtures and append demo logs")
    demo_parser.add_argument("fixtures_dir")
    demo_parser.add_argument("outputs_dir")
    demo_parser.add_argument("log_jsonl")
    demo_parser.add_argument("--run-ids", nargs="+", required=True)

    return parser


def evaluate_fixture(input_path: str, output_path: str, run_id: str, log_jsonl: str) -> dict:
    tracker = CheckpointTracker()
    result = tracker.evaluate(load_json(input_path), run_id=run_id, source_path=input_path)
    write_json(output_path, result)
    append_jsonl(log_jsonl, build_log_record(result))
    return result


def run_demo(fixtures_dir: str, outputs_dir: str, log_jsonl: str, run_ids: list[str]) -> dict:
    tracker = CheckpointTracker()
    fixtures = sorted(Path(fixtures_dir).glob("*.json"))
    runs = []
    for run_id in run_ids:
        produced = []
        for fixture in fixtures:
            result = tracker.evaluate(load_json(fixture), run_id=run_id, source_path=str(fixture))
            output_path = Path(outputs_dir) / f"{fixture.stem}_{run_id}_decision.json"
            write_json(output_path, result)
            append_jsonl(log_jsonl, build_log_record(result))
            produced.append(
                {
                    "fixture": fixture.name,
                    "output_path": str(output_path),
                    "verdict": result["verdict"],
                }
            )
        runs.append({"run_id": run_id, "results": produced})
    summary = {"run_ids": run_ids, "runs": runs}
    write_json(Path(outputs_dir) / "demo_run_summary.json", summary)
    return summary


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    if args.command == "evaluate":
        evaluate_fixture(args.input_path, args.output_path, args.run_id, args.log_jsonl)
        return
    if args.command == "run-demo":
        run_demo(args.fixtures_dir, args.outputs_dir, args.log_jsonl, args.run_ids)
        return
    parser.error(f"unknown command: {args.command}")


if __name__ == "__main__":
    main()
