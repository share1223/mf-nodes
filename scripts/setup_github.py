#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""One-shot GitHub bootstrap for mf-nodes.

Usage:
    python scripts/setup_github.py --token <PAT>

What it does:
  1. Verify the PAT and read the account login.
  2. Create (or reuse) the public repo <login>/mf-nodes.
  3. Push local main branch.
  4. Encrypt and upload CF_API_TOKEN / CF_ACCOUNT_ID as Actions secrets.
  5. Manually dispatch refresh-e2e.yml once and print verification URLs.

The token is never written to disk or printed.
"""
import argparse
import base64
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request

from nacl.public import PublicKey, SealedBox

REPO = "mf-nodes"
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
API = "https://api.github.com"


def api(path, token, method="GET", payload=None):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        API + path,
        data=data,
        method=method,
        headers={
            "Authorization": "Bearer " + token,
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "mf-nodes-bootstrap",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            raw = r.read()
            return r.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", "replace")
        try:
            body = json.loads(raw)
        except Exception:
            body = {"message": raw[:200]}
        return e.code, body


def load_env():
    env = {}
    path = os.path.join(ROOT, "scripts", ".env")
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def run(cmd):
    print("  $", " ".join(cmd[:3]) + (" ..." if len(cmd) > 3 else ""))
    p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    if p.returncode != 0:
        print(p.stdout[-2000:])
        print(p.stderr[-2000:])
        raise SystemExit("command failed: " + " ".join(cmd[:2]))
    return p.stdout.strip()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--token", help="GitHub PAT; omitted -> read stdin")
    args = ap.parse_args()
    token = (args.token or sys.stdin.read().strip()).strip()
    if not token:
        raise SystemExit("No PAT provided.")

    env = load_env()
    # scripts/.env uses CLOUDFLARE_* keys; Actions secrets use CF_* names.
    secret_values = {
        "CF_API_TOKEN": env.get("CF_API_TOKEN") or env.get("CLOUDFLARE_API_TOKEN"),
        "CF_ACCOUNT_ID": env.get("CF_ACCOUNT_ID") or env.get("CLOUDFLARE_ACCOUNT_ID"),
    }
    for key, value in secret_values.items():
        if not value:
            raise SystemExit("Missing " + key + " in scripts/.env")

    print("[1/5] Verify PAT ...")
    code, user = api("/user", token)
    if code != 200:
        raise SystemExit("PAT rejected: HTTP %s %s" % (code, user.get("message")))
    login = user["login"]
    print("  account:", login)

    print("[2/5] Create/reuse repo %s/%s ..." % (login, REPO))
    code, repo = api(
        "/user/repos",
        token,
        "POST",
        {
            "name": REPO,
            "description": "VLESS node end-to-end dashboard with automated refresh",
            "private": False,  # public repo: unlimited Actions minutes for the 30-min cron
            "auto_init": False,
            "has_issues": False,
            "has_projects": False,
            "has_wiki": False,
        },
    )
    if code == 422:  # already exists
        code, repo = api("/repos/%s/%s" % (login, REPO), token)
    if code not in (200, 201):
        raise SystemExit("Repo setup failed: HTTP %s %s" % (code, repo.get("message")))
    full_name = repo["full_name"]
    print("  repo:", repo["html_url"], "(public)")

    print("[3/5] Push main ...")
    auth_remote = "https://x-access-token:%s@github.com/%s.git" % (token, full_name)
    run(["git", "remote", "remove", "origin"]) if subprocess.run(
        ["git", "remote", "get-url", "origin"], cwd=ROOT, capture_output=True
    ).returncode == 0 else None
    run(["git", "remote", "add", "origin", auth_remote])
    run(["git", "push", "-u", "origin", "main"])
    # Do not keep the credential in .git/config.
    run(["git", "remote", "set-url", "origin", "https://github.com/%s.git" % full_name])

    print("[4/5] Upload Actions secrets ...")
    code, keyinfo = api("/repos/%s/actions/secrets/public-key" % full_name, token)
    if code != 200:
        raise SystemExit("Cannot read public key: HTTP %s %s" % (code, keyinfo.get("message")))
    pub = PublicKey(base64.b64decode(keyinfo["key"]))
    for name in ("CF_API_TOKEN", "CF_ACCOUNT_ID"):
        encrypted = base64.b64encode(SealedBox(pub).encrypt(secret_values[name].encode("utf-8"))).decode()
        code, res = api(
            "/repos/%s/actions/secrets/%s" % (full_name, name),
            token,
            "PUT",
            {"encrypted_value": encrypted, "key_id": keyinfo["key_id"]},
        )
        if code not in (200, 201, 204):
            raise SystemExit("Secret %s failed: HTTP %s %s" % (name, code, res.get("message")))
        print("  secret", name, "OK")

    print("[5/5] Trigger first run ...")
    code, res = api(
        "/repos/%s/actions/workflows/refresh-e2e.yml/dispatches" % full_name,
        token,
        "POST",
        {"ref": "main"},
    )
    if code not in (200, 201, 204):
        print("  dispatch warning: HTTP %s %s" % (code, res.get("message")))
    else:
        print("  dispatched")

    print("")
    print("DONE")
    print("Repo     :", repo["html_url"])
    print("Actions  :", repo["html_url"] + "/actions")
    print("Site     : https://mf.share1223.loc.cc/")


if __name__ == "__main__":
    main()
