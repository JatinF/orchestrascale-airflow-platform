"""Onboarding CLI. Writes a DAG and prints the namespace it belongs to."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from orchestrascale.policy import load_tenants
from orchestrascale.sdk import onboard


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="orchestrascale")
    sub = parser.add_subparsers(dest="command", required=True)
    create = sub.add_parser("onboard")
    create.add_argument("--tenant", required=True)
    create.add_argument("--out", required=True)
    args = parser.parse_args(argv)
    if args.tenant not in load_tenants():
        raise SystemExit(f"unknown tenant {args.tenant}")
    result = onboard(args.tenant, Path(args.out))
    print(json.dumps({"tenant": result["tenant"], "namespace": result["namespace"], "dag_path": result["dag_path"]}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
