#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""本机（国内网络）实测 /api/nodes 节点，把三平台失败的 host:port 写入 data/blocklist.json。

用法：
  python scripts/local_verify.py                 # 拉线上节点实测并更新黑名单
  python scripts/local_verify.py --dry-run       # 只报告，不写文件
  python scripts/local_verify.py --input x.json  # 用指定 JSON 文件
  python scripts/local_verify.py --prune-days 7  # 顺带清理 7 天前写入的 host 条目
  python scripts/local_verify.py --remove HOST:PORT [HOST:PORT ...]  # 手动移除误杀条目
"""
import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.parse
from datetime import datetime, timezone

import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import _test_cn_nodes as tcn  # noqa: E402  复用 build_cfg / wait_port / TESTS / SB / UA

BLOCKLIST = os.path.join(ROOT, "data", "blocklist.json")
API = "https://mf.share1223.loc.cc/api/nodes"
TRIPLE = ("google", "youtube", "x")


def utc_now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_blocklist():
    if os.path.exists(BLOCKLIST):
        with open(BLOCKLIST, encoding="utf-8") as f:
            d = json.load(f)
        d.setdefault("hosts", [])
        d.setdefault("domains", [])
        d.setdefault("history", {})
        return d
    return {"updated_at": utc_now(), "note": "本机国内网络实测失败的 host:port（或 host / 主域名）",
            "hosts": [], "domains": [], "history": {}}


def save_blocklist(d):
    with open(BLOCKLIST, "w", encoding="utf-8", newline="\n") as f:
        json.dump(d, f, ensure_ascii=False, indent=2)
        f.write("\n")


def fetch_nodes():
    r = requests.get(API, timeout=25, verify=False)
    r.raise_for_status()
    return r.json().get("nodes", [])


def test_node(node, port):
    """返回 (ok, detail)。三平台全部 http 200/204 才算通过。"""
    tmp = tempfile.mkdtemp(prefix="mf_verify_")
    cfg_path = os.path.join(tmp, f"cfg_{port}.json")
    log_path = os.path.join(tmp, f"log_{port}.txt")
    with open(cfg_path, "w", encoding="utf-8") as f:
        json.dump(tcn.build_cfg(node, port), f)
    lf = open(log_path, "w", encoding="utf-8")
    proc = subprocess.Popen([tcn.SB, "run", "-c", cfg_path], stdout=lf, stderr=lf,
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    ok = True
    errors = []
    try:
        if not tcn.wait_port(port):
            return False, "sing-box inbound not ready"
        prox = {"http": f"http://127.0.0.1:{port}", "https": f"http://127.0.0.1:{port}"}
        for name, url in tcn.TESTS:
            if name not in TRIPLE:
                continue
            try:
                r = requests.get(url, proxies=prox, timeout=15,
                                 headers={"user-agent": tcn.UA}, allow_redirects=True)
                if r.status_code not in (200, 204):
                    ok = False
                    errors.append(f"{name}=http{r.status_code}")
            except Exception as e:
                ok = False
                errors.append(f"{name}={type(e).__name__}")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except Exception:
            proc.kill()
        lf.close()
    return ok, (", ".join(errors) if errors else "ok")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", help="节点 JSON 文件路径（默认拉线上 /api/nodes）")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--prune-days", type=int, default=0)
    ap.add_argument("--remove", nargs="*", default=[])
    args = ap.parse_args()

    bl = load_blocklist()
    changed = False
    if args.remove:
        rem = {s.lower() for s in args.remove}
        before = len(bl["hosts"])
        bl["hosts"] = [h for h in bl["hosts"] if h.lower() not in rem]
        for h in rem:
            bl.get("history", {}).pop(h, None)
        changed = True
        print(f"removed {before - len(bl['hosts'])} blocklist entries")
    if args.prune_days > 0:
        cutoff = time.time() - args.prune_days * 86400
        hist = bl.get("history", {})
        before = len(bl["hosts"])
        bl["hosts"] = [h for h in bl["hosts"]
                       if (h not in hist) or (hist[h].get("ts", 0) >= cutoff)]
        changed = True
        print(f"pruned {before - len(bl['hosts'])} entries older than {args.prune_days}d")

    if args.input:
        with open(args.input, encoding="utf-8") as f:
            nodes = json.load(f).get("nodes", [])
    else:
        nodes = fetch_nodes()
    if not nodes:
        print("no nodes to verify")
        if changed and not args.dry_run:
            bl["updated_at"] = utc_now()
            save_blocklist(bl)
        return

    added = 0
    passed = 0
    blset = {h.lower() for h in bl["hosts"]}
    for i, node in enumerate(nodes):
        key = f'{node["host"]}:{node["port"]}'
        ok, detail = test_node(node, 21100 + i)
        print(f'{"OK  " if ok else "FAIL"} {node.get("name","")} {key}  {detail}', flush=True)
        if ok:
            passed += 1
            blset.discard(key.lower())
            bl.get("history", {}).pop(key, None)
        else:
            if key.lower() not in blset:
                bl["hosts"].append(key)
                blset.add(key.lower())
                added += 1
            bl.setdefault("history", {})[key] = {"ts": time.time(), "at": utc_now(), "reason": detail}

    print(f"LOCAL_OK={passed}/{len(nodes)}  added_to_blocklist={added}")
    if not args.dry_run:
        bl["updated_at"] = utc_now()
        save_blocklist(bl)
        print(f"wrote {BLOCKLIST} (total {len(bl['hosts'])} hosts)")
    else:
        print("dry-run: blocklist not written")


if __name__ == "__main__":
    main()
