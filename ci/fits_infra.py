#!/usr/bin/env python3
"""Whether a new server image fits what quantlay-infra deploys, before it is promoted there.

The server's image and the settings it starts with change apart: the image here, the settings in quantlay-infra's
platform/agent-harness. An image promoted while main's settings name something it lacks, or lack something it needs,
stops when Flux rolls it. So before ci/promote.py commits a digest, this clones quantlay-infra's main and runs its
deploy check (ci/deploy_check.py) with the new image in place of the one main pins: the server's own
`python -m ap_server --check`, inside the new image, over main's settings. When the image doesn't fit, it isn't
promoted, and the schedule tries again each tick, so the image lands once the settings it needs do.

  python3 ci/fits_infra.py --image registry.local:5000/agent-harness/agent-server@sha256:…

Exits 0 when the image fits (or quantlay-infra has no deploy check yet), else non-zero: 1 when it doesn't fit, 2 when
the check couldn't run. Either way the image waits.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import promote  # noqa: E402  (the same promote.py every repository carries)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--image", required=True, help="the new image: <name>@sha256:<digest>")
    args = parser.parse_args()
    name, _, digest = args.image.partition("@")
    if not name or not re.fullmatch(r"sha256:[a-f0-9]{64}", digest):
        sys.exit(f"--image is <name>@sha256:<digest>: {args.image!r}")
    token = promote.infra_token()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "infra"
        subprocess.run(["git", "clone", "-q", "--depth", "1",
                        f"https://x-access-token:{token}@github.com/{promote.INFRA}.git", str(root)], check=True)
        check = root / "ci" / "deploy_check.py"
        if not check.exists():
            print(f"{promote.INFRA} has no deploy check yet: nothing to hold the image for")
            return 0
        return subprocess.run([sys.executable, str(check), "--root", str(root), "--image", f"{name}={digest}"]).returncode


if __name__ == "__main__":
    sys.exit(main())
