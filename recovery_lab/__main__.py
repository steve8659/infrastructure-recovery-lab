"""Command-line entry point for the controlled infrastructure incidents."""

import argparse
import json

from .lab import SCENARIOS, run_scenario


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=("all", *SCENARIOS), default="all")
    parser.add_argument("--json", action="store_true", help="emit the complete probe evidence")
    options = parser.parse_args()
    selected = SCENARIOS if options.scenario == "all" else (options.scenario,)
    reports = [run_scenario(scenario) for scenario in selected]
    if options.json:
        print(json.dumps({"report_version": 1, "scenarios": reports}, indent=2, sort_keys=True))
        return
    for report in reports:
        verification = report["verification"]
        mitigation = report["mitigation"]
        print(f"{report['scenario']} recovered")
        print(f"  Cause: {report['detected_cause']}")
        print(f"  Route: {mitigation['from']} -> {mitigation['to']}")
        print(f"  Failed client probes during fault: {verification['failed_client_probes_during']}")
        print(f"  Exact records recovered per client: {verification['verified_records_per_client']}")
        print(f"  Detection to verified recovery: {verification['detection_to_verified_recovery_ms']} ms")


if __name__ == "__main__":
    main()
