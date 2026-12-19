"""Command line for all MiniBank workers and operator tools."""

import argparse
import json
import math
from pathlib import Path

from minibank import benchmark, categorization, cdc, enrichment, fraud, generator, operations, warehouse
from minibank.runtime import log


def nonnegative(value: str) -> float:
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise argparse.ArgumentTypeError("expected a finite nonnegative number")
    return number


def natural(value: str) -> int:
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("expected a nonnegative integer")
    return number


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description="MiniBank Stream synthetic data platform")
    actions = root.add_subparsers(dest="action", required=True)
    for name in ("enricher", "warehouse", "fraud", "cdc"):
        actions.add_parser(name, help=f"run the {name} service")
    actions.add_parser("migrate", help="apply the warehouse schema")
    actions.add_parser("checksum", help="fingerprint current warehouse fact rows")

    generate = actions.add_parser("generate", help="produce synthetic Kafka transactions")
    generate.add_argument("--count", type=natural, default=1000)
    generate.add_argument("--rate", type=nonnegative, default=0, help="messages per second, 0 for uncapped")
    generate.add_argument("--duplicate-rate", type=nonnegative, default=0.02)
    generate.add_argument("--late-rate", type=nonnegative, default=0.05)
    generate.add_argument("--poison-rate", type=nonnegative, default=0.01)
    generate.add_argument("--reversal-rate", type=nonnegative, default=0.02)
    generate.add_argument("--burst-size", type=natural, default=0)
    generate.add_argument("--seed", type=int)
    generate.add_argument("--run-id", help="unique lowercase identifier for later verification")

    replay = actions.add_parser("replay", help="republish a retained source record by Kafka coordinates")
    replay.add_argument("--partition", type=natural, required=True)
    replay.add_argument("--offset", type=natural, required=True)
    replay.add_argument("--replacement", type=Path, help="path to a corrected synthetic JSON transaction")

    for action, description in (
        ("verify", "check a generator run against enrichment, DLQ and the warehouse"),
        ("alerts", "show deduplicated alerts for a generator run"),
    ):
        check = actions.add_parser(action, help=description)
        check.add_argument("--run-id", required=True)

    demo = actions.add_parser("demo", help="exercise and verify the full pipeline")
    demo.add_argument("--timeout", type=natural, default=150)
    core_demo = actions.add_parser("demo-core", help="verify the Kafka and PostgreSQL pipeline with local workers")
    core_demo.add_argument("--timeout", type=natural, default=90)
    bench = actions.add_parser("benchmark", help="compare per-row and batched PostgreSQL inserts")
    bench.add_argument("--rows", type=natural, default=10000)
    latency = actions.add_parser("benchmark-enrichment", help="measure model-backed enrichment latency")
    latency.add_argument("--rows", type=natural, default=10000)
    train = actions.add_parser("train", help="train the synthetic category and fraud scoring models")
    train.add_argument("--output", type=Path, default=Path("artifacts/category-model.json"))

    drift = actions.add_parser("drift", help="compare recent warehouse data with training distributions")
    drift.add_argument("--hours", type=nonnegative, default=24)
    drift.add_argument("--threshold", type=nonnegative, default=0.25)
    schedule = drift.add_mutually_exclusive_group()
    schedule.add_argument("--simulate-shift", action="store_true")
    schedule.add_argument("--every-hours", type=nonnegative, default=0)
    return root


def main() -> int:
    root = parser()
    args = vars(root.parse_args())
    action = args.pop("action")
    output: dict | list | None = None
    status = 0
    workers = {"enricher": enrichment.run, "warehouse": warehouse.run, "fraud": fraud.run, "cdc": cdc.run}
    try:
        if action in workers:
            workers[action]()
        elif action == "migrate":
            warehouse.migrate()
        elif action == "generate":
            generator.run(**args)
        elif action == "replay":
            operations.replay(**args)
        elif action == "verify":
            output = operations.verify(**args)
            status = 0 if output["ok"] else 1
        elif action == "checksum":
            output = operations.checksum()
        elif action == "alerts":
            output = operations.alerts(**args)
        elif action == "demo":
            output = operations.demo(**args)
        elif action == "demo-core":
            output = operations.core_demo(**args)
        elif action == "benchmark":
            output = benchmark.run(**args)
        elif action == "benchmark-enrichment":
            output = benchmark.enrichment_latency(**args)
        elif action == "train":
            output = categorization.train(**args)
        elif action == "drift":
            interval = args.pop("every_hours")
            if interval:
                operations.schedule_drift(args["hours"], args["threshold"], interval)
            else:
                output = operations.drift(**args)
    except (ValueError, RuntimeError) as error:
        if action in workers:
            log("worker_failed", service=action, error_type=type(error).__name__)
        else:
            log("command_failed", command=action, message=str(error))
        return 1
    except Exception as error:
        log("command_failed", command=action, error_type=type(error).__name__)
        if action in workers:
            return 1
        raise
    if output is not None:
        print(json.dumps(output, ensure_ascii=False, indent=2))
    return status


if __name__ == "__main__":
    raise SystemExit(main())
