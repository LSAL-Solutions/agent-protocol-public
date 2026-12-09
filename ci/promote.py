#!/usr/bin/env python3
"""Promote an image digest into quantlay-infra, where Flux applies it. The same script as
quantlay-agent's ci/promote.py (owner 2026-10-01: "hook the automation up"); the harness promotes into
platform/agent-harness/kustomization.yaml with --env shared --overlay (owner 2026-10-06: builds, pushes and
keys belong to CI/CD).

CI never applies to the cluster: it commits the digest to apps/<app>/overlays/<env>/kustomization.yaml
(or, for a platform service, the kustomization named by --overlay) and Flux does the rest, so git is
the one record of what runs. The commit names the source commit and
its tree; production takes the digest lab ran when main's tree is the tree lab built (--from-lab).

Credentials: the CI GitHub App (env QUANTLAY_CI_APP_ID and QUANTLAY_CI_APP_KEY, projected into the
runner pods from OpenBao) mints an installation token for quantlay-infra.

  python3 ci/promote.py --app quantlay --image registry.local:5000/quantlay/web --env lab --digest sha256:… --tree <git tree>
  python3 ci/promote.py --app quantlay --image registry.local:5000/quantlay/web --env prod --from-lab --tree <git tree>
  python3 ci/promote.py --app quantlay-ops --image registry.local:5000/quantlay/ops --env shared \
      --overlay platform/quantlay-ops/kustomization.yaml --digest sha256:… --tree <git tree>
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

INFRA = "LSAL-Solutions/quantlay-infra"
API = "https://api.github.com"


def _jwt(app_id: str, key: str) -> str:
    import jwt  # PyJWT with cryptography, baked into the runner image

    now = int(time.time())
    return jwt.encode({"iat": now - 60, "exp": now + 540, "iss": app_id}, key, algorithm="RS256")


def _get(url: str, token: str, method: str = "GET") -> dict:
    request = urllib.request.Request(url, method=method, headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"})
    with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310 (GitHub's API)
        return json.loads(response.read() or b"{}")



def _api(url: str, token: str, method: str = "GET", body: dict | None = None):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
               **({"Content-Type": "application/json"} if data else {})}
    request = urllib.request.Request(url, data=data, method=method, headers=headers)
    with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310 (GitHub's API)
        return json.loads(response.read() or b"{}")


def land(root: Path, token: str, branch: str, title: str) -> str:
    """Land the promotion on infra's main through a pull request: main and development take no direct pushes. The
    commit goes to its own branch, a pull request opens and is merged at once; when another promotion landed first,
    this one is replayed on top of it and tried again. Returns the merge commit."""
    repo = f"{API}/repos/{INFRA}"
    for _attempt in range(5):
        git("push", "-q", "-f", "origin", f"HEAD:refs/heads/{branch}", cwd=root)
        head = git("rev-parse", "HEAD", cwd=root)
        found = _api(f"{repo}/pulls?state=open&head={INFRA.split('/')[0]}:{branch}", token)
        pr = found[0] if found else _api(f"{repo}/pulls", token, "POST", {
            "title": title, "head": branch, "base": "main",
            "body": "An image promotion from CI (`ci/promote.py`): main takes changes only through pull requests."})
        for _wait in range(4):   # GitHub works out whether a pull request can merge a moment after it opens
            try:
                merged = _api(f"{repo}/pulls/{pr['number']}/merge", token, "PUT",
                              {"merge_method": "merge", "sha": head, "commit_title": f"{title} (#{pr['number']})"})
            except urllib.error.HTTPError as error:
                if error.code not in (405, 409, 422):
                    raise
                time.sleep(3)
                continue
            try:
                _api(f"{repo}/git/refs/heads/{branch}", token, "DELETE")
            except urllib.error.HTTPError:
                pass   # the repository deletes merged branches itself
            return merged["sha"]
        # another promotion landed first: replay this one on top of it
        git("pull", "-q", "--rebase", "origin", "main", cwd=root)
    sys.exit("could not land the promotion on quantlay-infra")

def infra_token() -> str:
    app_id, key = os.environ.get("QUANTLAY_CI_APP_ID"), os.environ.get("QUANTLAY_CI_APP_KEY")
    if not app_id or not key:
        sys.exit("QUANTLAY_CI_APP_ID / QUANTLAY_CI_APP_KEY are not set on this runner")
    jwt_token = _jwt(app_id, key)
    installation = _get(f"{API}/repos/{INFRA}/installation", jwt_token)["id"]
    return _get(f"{API}/app/installations/{installation}/access_tokens", jwt_token, method="POST")["token"]


def git(*args: str, cwd: Path) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def overlay(root: Path, app: str, env: str, explicit: str | None = None) -> Path:
    if explicit is not None:
        if explicit.startswith("/") or ".." in Path(explicit).parts or not explicit.endswith("kustomization.yaml"):
            sys.exit(f"--overlay must be a kustomization.yaml inside {INFRA}: {explicit}")
        path = root / explicit
    else:
        path = root / "apps" / app / "overlays" / env / "kustomization.yaml"
    if not path.exists():
        sys.exit(f"{path.relative_to(root)} does not exist in {INFRA}")
    return path


def read_digest(text: str, image: str) -> tuple[str | None, str | None]:
    """The digest an overlay pins for the image, and the tree it was built from (the comment after it)."""
    found = re.search(rf"-\s+name:\s*{re.escape(image)}\s*\n\s+digest:\s*(sha256:[a-f0-9]{{64}})(?:\s*#\s*tree\s+([a-f0-9]{{40}}))?", text)
    return (found.group(1), found.group(2)) if found else (None, None)


def write_digest(text: str, image: str, digest: str, tree: str) -> str:
    entry = f"- name: {image}\n    digest: {digest}  # tree {tree}"
    pattern = rf"-\s+name:\s*{re.escape(image)}\s*\n\s+digest:\s*sha256:[a-f0-9]{{64}}[^\n]*"
    if re.search(pattern, text):
        return re.sub(pattern, entry, text, count=1)
    if re.search(r"^images:\s*$", text, re.M):
        return re.sub(r"^images:\s*$", "images:\n  " + entry, text, count=1, flags=re.M)
    return text.rstrip("\n") + "\nimages:\n  " + entry + "\n"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--app", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--env", choices=("lab", "prod", "shared"), required=True)   # shared: one instance for both
    parser.add_argument("--overlay", help="the kustomization.yaml to write, relative to quantlay-infra "
                        "(default apps/<app>/overlays/<env>/kustomization.yaml; a platform service names its own)")
    parser.add_argument("--digest")
    parser.add_argument("--tree", required=True, help="the git tree the image was built from")
    parser.add_argument("--from-lab", action="store_true", help="production takes the digest lab runs for this same tree")
    parser.add_argument("--source", default=os.environ.get("GITHUB_SHA", ""))
    args = parser.parse_args()

    token = infra_token()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "infra"
        subprocess.run(["git", "clone", "-q", "--depth", "1", f"https://x-access-token:{token}@github.com/{INFRA}.git", str(root)], check=True)
        git("config", "user.name", "quantlay-ci[bot]", cwd=root)
        git("config", "user.email", "quantlay-ci@users.noreply.github.com", cwd=root)
        digest = args.digest
        if args.from_lab:
            digest, lab_tree = read_digest(overlay(root, args.app, "lab").read_text(), args.image)
            if digest is None or lab_tree != args.tree:
                # main's tree is not the tree lab ran: say so and let the workflow build it instead
                print(json.dumps({"promoted": False, "reason": "lab did not run this tree", "lab_tree": lab_tree}))
                Path(os.environ.get("GITHUB_OUTPUT", os.devnull)).open("a").write("promoted=false\n")
                return
        if not digest or not re.fullmatch(r"sha256:[a-f0-9]{64}", digest):
            sys.exit(f"not a digest: {digest!r}")
        path = overlay(root, args.app, args.env, args.overlay)
        before = path.read_text()
        after = write_digest(before, args.image, digest, args.tree)
        if after == before:
            print(json.dumps({"promoted": True, "unchanged": True, "digest": digest}))
            Path(os.environ.get("GITHUB_OUTPUT", os.devnull)).open("a").write("promoted=true\n")
            return
        path.write_text(after)
        git("add", str(path.relative_to(root)), cwd=root)
        git("commit", "-q", "-m", f"{args.app} → {args.env}: {args.image.rsplit('/', 1)[-1]}@{digest[7:19]} from {args.source[:12]}", cwd=root)
        merged = land(root, token, f"promote/{args.app}-{args.env}-{digest[7:19]}",
                      git("log", "-1", "--format=%s", cwd=root))
        print(json.dumps({"promoted": True, "env": args.env, "digest": digest, "infra": merged}))
        Path(os.environ.get("GITHUB_OUTPUT", os.devnull)).open("a").write("promoted=true\n")


if __name__ == "__main__":
    main()
