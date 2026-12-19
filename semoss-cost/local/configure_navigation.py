"""Generate public native-menu configuration from the cost plugin environment."""

import argparse
import json
import os
from pathlib import Path
from tempfile import mkstemp

from semoss_cost.platform import is_cost_enabled
from semoss_cost.platform_client import PlatformSettings


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path(__file__).resolve().parents[1] / "data" / "instance" / "cost-plugin.json",
    )
    args = parser.parse_args()
    enabled = is_cost_enabled()
    config: dict[str, bool | str] = {"enabled": enabled}
    if enabled:
        settings = PlatformSettings(
            base_url=os.environ.get("SEMOSS_COST_PLATFORM_URL", "https://localhost:8443/Monolith"),
            public_url=os.environ.get("SEMOSS_COST_PUBLIC_URL", "http://127.0.0.1:8767"),
        )
        config["url"] = settings.public_url
    args.output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    descriptor, temporary_name = mkstemp(dir=args.output.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w") as output:
            output.write(json.dumps(config, indent=2) + "\n")
        temporary.chmod(0o644)
        temporary.replace(args.output)
    finally:
        temporary.unlink(missing_ok=True)
    print(f"Native cost navigation configured: {'enabled' if enabled else 'disabled'}")


if __name__ == "__main__":
    main()
