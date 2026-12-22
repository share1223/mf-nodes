#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""discover_sources.py —— 自动发现新的 GitHub 免费节点源（借鉴 wzdnzd/aggregator 的 GitHub 爬虫思路）。

每轮 workflow 在实测前运行：搜索最近更新的 free-node/vless/clash 仓库 → 扫描订阅文件 →
验证能解析出 vless 节点（≥ MIN_NODES）→ 追加进 scripts/sources.txt（去重、限个数）。

用法：
  python scripts/discover_sources.py --max-add 8 --pages 2
  python scripts/discover_sources.py --dry          # 只打印不写文件

Token：环境变量 GITHUB_TOKEN（Actions 自带）或 GITHUB_PAT（scripts/.env）。
"""
import argparse
import base64
import io
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
SRC_FILE = os.path.join(HERE, "sources.txt")
sys.path.insert(0, HERE)
import singbox_check as sb  # noqa: E402  (用于 parse_clash_proxies / 复用解析)

MIN_NODES = 5
CAND_KEYS = ("sub", "vless", "clash", "node", "all", "config", "free", "best", "mihomo", "yaml", "yml", "txt", "base64", "v2ray")


def load_token() -> str:
    t = os.environ.get("GITHUB_TOKEN") or os.environ.get("GITHUB_PAT") or ""
    if not t:
        try:
            for ln in io.open(os.path.join(HERE, ".env"), encoding="utf-8"):
                if ln.startswith("GITHUB_PAT="):
                    t = ln.strip().split("=", 1)[1]
                    break
        except Exception:
            pass
    return t.strip()


def gh_get(path: str, token: str, raw: bool = False, timeout: int = 25, retries: int = 2):
    hdr = {"User-Agent": "mf-discover", "Accept": "application/vnd.github+json"}
    if token:
        hdr["Authorization"] = "Bearer " + token
    if raw:
        hdr["Accept"] = "application/vnd.github.raw"
    url = "https://api.github.com" + path
    for i in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=hdr)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                body = r.read()
            if raw:
                return body.decode("utf-8", "ignore")
            return json.loads(body)
        except Exception as e:
            if i >= retries:
                return None
            time.sleep(1.5)


def http_get_text(url: str, timeout: int = 15) -> str:
    """抓订阅链接正文（不校验返回码，失败返回空串）。"""
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "v2rayN/6.31"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read().decode("utf-8", "ignore")
    except Exception:
        return ""


def count_vless(txt: str) -> int:
    if not txt:
        return 0
    n = txt.count("vless://")
    if n:
        return n
    t = txt.strip()
    if t and "://" not in t[:200]:
        try:
            dec = base64.b64decode(t.replace("\n", "").replace("\r", "") + "=" * (-len(t) % 4)).decode("utf-8", "ignore")
            n = dec.count("vless://")
            if n:
                return n
        except Exception:
            pass
    try:
        return len(sb.parse_clash_proxies(txt))
    except Exception:
        return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-add", type=int, default=8)
    ap.add_argument("--pages", type=int, default=2)
    ap.add_argument("--days", type=int, default=10)
    ap.add_argument("--dry", action="store_true")
    args = ap.parse_args()

    token = load_token()
    if not token:
        print("discover: 无 GITHUB_TOKEN/GITHUB_PAT，跳过")
        return 0

    existing = []
    try:
        existing = [l.strip() for l in io.open(SRC_FILE, encoding="utf-8") if l.strip() and not l.startswith("#")]
    except Exception:
        pass
    existing_set = set(existing)
    have_repos = set()
    for u in existing:
        m = re.match(r"https?://raw\.githubusercontent\.com/([^/]+/[^/]+)/", u)
        if m:
            have_repos.add(m.group(1).lower())

    since = time.strftime("%Y-%m-%d", time.gmtime(time.time() - args.days * 86400))
    queries = [
        "vless free nodes pushed:>" + since,
        "v2ray free nodes pushed:>" + since,
        "clash free nodes pushed:>" + since,
        "vless subscription pushed:>" + since,
        "免费节点 vless pushed:>" + since,
    ]

    repos = {}
    for q in queries:
        for page in range(1, max(1, args.pages) + 1):
            d = gh_get("/search/repositories?q=" + urllib.parse.quote(q)
                       + f"&sort=updated&order=desc&per_page=30&page={page}", token, timeout=25)
            items = (d or {}).get("items") or []
            for it in items:
                fn = it.get("full_name", "")
                if not fn or fn.lower() in have_repos:
                    continue
                repos.setdefault(fn, {"branch": it.get("default_branch") or "main", "stars": it.get("stargazers_count", 0)})
    print(f"discover: 新候选仓库 {len(repos)} 个（已有 {len(have_repos)} 个源仓库）", flush=True)

    added = []
    checked_repos = 0
    for repo, meta in repos.items():
        if len(added) >= args.max_add:
            break
        checked_repos += 1
        if checked_repos > 20:
            break
        br = meta["branch"]
        tree = gh_get(f"/repos/{repo}/git/trees/{urllib.parse.quote(br)}?recursive=1", token, timeout=30)
        if not tree:
            continue
        paths = [x["path"] for x in (tree.get("tree") or []) if x.get("type") == "blob"
                 and 500 < (x.get("size") or 0) < 2_500_000]

        def _score(p):
            pl = p.lower()
            base = pl.split("/")[-1]
            if any(b in base for b in ("readme", "license", "package", ".py", ".md", ".js", ".sh", ".ts", ".go")):
                return -1
            sc = 0
            for k, w in (("sub", 5), ("vless", 4), ("v2ray", 4), ("all", 3), ("best", 3),
                         ("node", 2), ("clash", 1), ("base64", 2)):
                if k in pl:
                    sc += w
            if pl.endswith((".txt", ".yaml", ".yml", ".json", "")):
                sc += 2
            if p.count("/") <= 2:
                sc += 1
            return sc

        cands = [p for p in sorted(paths, key=lambda p: (-_score(p), len(p))) if _score(p) > 0][:4]
        repo_added = 0
        for path in cands:
            if len(added) >= args.max_add:
                break
            qp = urllib.parse.quote(path)
            txt = gh_get(f"/repos/{repo}/contents/{qp}?ref={urllib.parse.quote(br)}", token, raw=True, timeout=30)
            cnt = count_vless(txt or "")
            if cnt < MIN_NODES:
                continue
            url = f"https://raw.githubusercontent.com/{repo}/{br}/{path}"
            if url in existing_set:
                continue
            existing.append(url)
            existing_set.add(url)
            added.append((url, cnt))
            repo_added += 1
            print(f"  + {cnt:>5} vless | {url[:120]}", flush=True)
            if repo_added >= 1:
                break  # 每仓库最多加 1 个源，防止单一仓库占满

    # ---- 第二轮：GitHub issues 公开订阅链接（借鉴 wzdnzd/aggregator 的 GitHub issues 搜索爬取）----
    if len(added) < args.max_add:
        issue_urls = []
        try:
            iq = ['"/api/v1/client/subscribe?token="', '"免费节点" 订阅', '"vless" 订阅']
            for q in iq:
                for page in (1, 2):
                    d = gh_get("/search/issues?q=" + urllib.parse.quote(q)
                               + f"&sort=created&order=desc&per_page=100&page={page}", token, timeout=25)
                    items = (d or {}).get("items") or []
                    for it in items:
                        body = (it.get("body") or "") + " " + (it.get("title") or "")
                        for m in re.findall(r"https?://[^\s\"'<>)\]},]+(?:/api/v1/client/subscribe\?token=[A-Za-z0-9]+|/link/[A-Za-z0-9]+)", body, flags=re.I):
                            issue_urls.append(m)
                    if not items:
                        break
                    time.sleep(1)
        except Exception as e:
            print("discover: issues 爬取失败", type(e).__name__, flush=True)
        print(f"discover: issues 找到 {len(issue_urls)} 个订阅链接候选", flush=True)
        seen_u = set()
        for u in issue_urls:
            if len(added) >= args.max_add:
                break
            ul = u.lower()
            if u in existing_set or u in seen_u:
                continue
            if any(b in ul for b in ("example.com", "your", "xxx", "subconverter", "sub?", "127.0.0.1", "localhost")):
                continue
            seen_u.add(u)
            txt = http_get_text(u)
            cnt = count_vless(txt or "")
            print(f"discover: issues 订阅测试 {cnt:>4} vless | {u[:110]}", flush=True)
            if cnt >= MIN_NODES:
                existing.append(u)
                existing_set.add(u)
                added.append((u, cnt))

    if added and not args.dry:
        with io.open(SRC_FILE, "w", encoding="utf-8", newline="\n") as f:
            f.write("\n".join(existing) + "\n")
        print(f"discover: 已追加 {len(added)} 个新源（sources.txt 现 {len(existing)} 条）", flush=True)
    elif added:
        print(f"discover: 共发现 {len(added)} 个可用新源（--dry 未写入）", flush=True)
    else:
        print(f"discover: 本轮没有发现可用新源（扫描 {checked_repos} 仓）", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
