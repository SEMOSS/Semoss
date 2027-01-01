"""``python -m semoss_cost``: check the settings, or check them and then serve."""

import argparse
import sys

from semoss_cost.preflight import render, run_checks

DEFAULT_PORT = 8767


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m semoss_cost", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("check", help="report every settings problem, then exit")
    check.add_argument(
        "--online",
        action="store_true",
        help="also make read-only calls: SEMOSS's address, and which AWS partition the "
        "credentials are in",
    )
    serve = commands.add_parser("serve", help="check the settings, then start the service")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=DEFAULT_PORT)
    args = parser.parse_args(argv)
    findings = run_checks(online=args.command == "check" and args.online)
    failed = any(item.level == "error" for item in findings)
    if args.command == "check" or failed:
        print(
            render(findings), file=sys.stderr if failed and args.command == "serve" else sys.stdout
        )
        return 1 if failed else 0
    import uvicorn

    from semoss_cost.platform import create_platform_app

    # One worker: the sign-in sessions and the ledger writer live in this process.
    uvicorn.run(create_platform_app, factory=True, host=args.host, port=args.port, workers=1)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
