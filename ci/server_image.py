#!/usr/bin/env python3
"""What the server image is built from, and whether quantlay-infra already runs it.

The server's image is the harness's platform image plus this package (`server/Dockerfile`), so it has two inputs:
the server's tree (`git rev-parse HEAD:server`) and the platform image quantlay-infra pins for the harness
(`platform/agent-harness/kustomization.yaml`, which agent-harness's CI promotes). The image carries its base as the
label `org.opencontainers.image.base.name`, and the pin's comment names the server tree it was built from
(`ci/promote.py`). When both match what infra pins now, there is nothing to build: the image job runs on every push
to main and on a schedule, so a new platform image is picked up within one tick and an unchanged one costs a check.

Writes `build`, `base` and `tree` to $GITHUB_OUTPUT (and prints them):

  python3 ci/server_image.py
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import promote  # noqa: E402  (the same promote.py every repository carries)

PLATFORM_IMAGE = os.environ.get("PLATFORM_IMAGE", "registry.local:5000/agent-harness/platform")
SERVER_IMAGE = os.environ.get("SERVER_IMAGE", "registry.local:5000/agent-harness/agent-server")
OVERLAY = os.environ.get("OVERLAY", "platform/agent-harness/kustomization.yaml")
BASE_LABEL = "org.opencontainers.image.base.name"
MANIFESTS = ", ".join((
    "application/vnd.oci.image.manifest.v1+json", "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json", "application/vnd.docker.distribution.manifest.list.v2+json",
))


def overlay_text(token: str) -> str:
    """The overlay as quantlay-infra's main has it now."""
    request = urllib.request.Request(f"{promote.API}/repos/{promote.INFRA}/contents/{OVERLAY}?ref=main", headers={
        "Authorization": f"Bearer {token}", "Accept": "application/vnd.github.raw"})
    with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310 (GitHub's API)
        return response.read().decode()


def registry_json(image: str, path: str, accept: str = MANIFESTS) -> dict:
    """GET from the image's registry (registry.local: plain HTTP inside the cluster)."""
    host, _, repository = image.partition("/")
    request = urllib.request.Request(f"http://{host}/v2/{repository}/{path}", headers={"Accept": accept})
    with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310 (the cluster's registry)
        return json.loads(response.read())


def base_of(image: str, digest: str) -> str | None:
    """The base an image of ours was built on, from its label; None when the registry can't say."""
    try:
        manifest = registry_json(image, f"manifests/{digest}")
        if "manifests" in manifest:  # an index: the arm64 image (the cluster's nodes)
            entry = next((m for m in manifest["manifests"] if (m.get("platform") or {}).get("architecture") == "arm64"),
                         manifest["manifests"][0])
            manifest = registry_json(image, f"manifests/{entry['digest']}")
        config = registry_json(image, f"blobs/{manifest['config']['digest']}", accept="*/*")
    except (OSError, ValueError, KeyError, StopIteration, IndexError):
        return None
    return ((config.get("config") or {}).get("Labels") or {}).get(BASE_LABEL)


def main() -> None:
    text = overlay_text(promote.infra_token())
    platform_digest, _ = promote.read_digest(text, PLATFORM_IMAGE)
    if not platform_digest:
        sys.exit(f"{OVERLAY} pins no digest for {PLATFORM_IMAGE}")
    base = f"{PLATFORM_IMAGE}@{platform_digest}"
    tree = subprocess.run(["git", "rev-parse", "HEAD:server"], check=True, capture_output=True, text=True).stdout.strip()
    pinned, pinned_tree = promote.read_digest(text, SERVER_IMAGE)
    if os.environ.get("FORCE") == "true":
        build, why = True, "asked for"
    elif not pinned:
        build, why = True, "quantlay-infra pins no server image yet"
    elif pinned_tree != tree:
        build, why = True, f"the server changed ({(pinned_tree or 'none')[:12]} -> {tree[:12]})"
    elif (built_on := base_of(SERVER_IMAGE, pinned)) != base:
        build, why = True, f"the platform image moved ({(built_on or 'unknown').rpartition('@')[2][7:19]} -> {platform_digest[7:19]})"
    else:
        build, why = False, f"quantlay-infra runs this server tree on this platform image ({pinned[7:19]})"
    print(json.dumps({"build": build, "why": why, "base": base, "tree": tree}))
    with open(os.environ.get("GITHUB_OUTPUT", os.devnull), "a") as out:
        out.write(f"build={'true' if build else 'false'}\nbase={base}\ntree={tree}\n")


if __name__ == "__main__":
    main()
