#!/usr/bin/env python3
"""中国方向参考延迟探测：从本机（国内网络）对线上可用节点 host:port 做 TCP 握手测速。

背景：云端 sing-box 实测运行在 GitHub Actions（海外机房），测到的是「机房 → 节点」。
本脚本在本机测「国内 → 节点」的 TCP 握手延迟（3 次取最小），POST 到 Cloudflare Worker
的 /api/cn-probe 存 KV；页面拉 /e2e.json 时自动合并为每个节点的 cn_ms 字段。

用法：
  python scripts/cn_probe.py                 # 探测一次并上传
  python scripts/cn_probe.py --daemon        # 每 60 秒轮询线上 e2e.json，有新一批就自动探测
  python scripts/cn_probe.py --dry           # 只测不上传（本地打印）
"""
import argparse
import io
import json
import os
import socket
import sys
import threading
import time
import urllib.request
import concurrent.futures as cf

HERE = os.path.dirname(os.path.abspath(__file__))
ENV_FILE = os.path.join(HERE, ".env")
DEFAULT_URL = "https://mf.share1223.loc.cc"


def load_env() -> dict:
    env = {}
    try:
        with io.open(ENV_FILE, encoding="utf-8") as f:
            for ln in f:
                ln = ln.strip()
                if ln and not ln.startswith("#") and "=" in ln:
                    k, v = ln.split("=", 1)
                    env[k.strip()] = v.strip()
    except Exception:
        pass
    return env


def fetch_e2e(base: str, timeout: int = 20) -> dict:
    url = base.rstrip("/") + "/api/nodes?t=" + str(int(time.time()))
    req = urllib.request.Request(url, headers={"User-Agent": "mf-cn-probe"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.load(r)


def tcp_ms(host: str, port: int, timeout: float = 2.0):
    """单次 TCP 握手耗时（毫秒）；失败返回 None。"""
    t0 = time.time()
    try:
        s = socket.create_connection((host, int(port)), timeout=timeout)
        s.close()
        return round((time.time() - t0) * 1000, 1)
    except Exception:
        return None


def probe_node(host: str, port: int, rounds: int = 3) -> float | None:
    """最多测 rounds 次，取最小成功值（避开首次握手冷启动与偶发抖动）。"""
    best = None
    for _ in range(rounds):
        v = tcp_ms(host, port)
        if v is not None and (best is None or v < best):
            best = v
        elif v is None and best is not None:
            break
    return best


def probe_all(nodes: list[dict], workers: int = 24, rounds: int = 3) -> list[dict]:
    out = []
    lock = threading.Lock()

    def one(n):
        ms = probe_node(n["host"], int(n["port"]), rounds)
        with lock:
            out.append({"host": n["host"], "port": int(n["port"]), "cn_ms": ms})

    with cf.ThreadPoolExecutor(max_workers=workers) as ex:
        list(ex.map(one, nodes))
    return out


def upload(base: str, key: str, items: list[dict], timeout: int = 20) -> dict:
    url = base.rstrip("/") + "/api/cn-probe"
    payload = json.dumps({"items": [x for x in items if x.get("cn_ms") is not None]}).encode("utf-8")
    req = urllib.request.Request(url, data=payload, method="POST", headers={
        "content-type": "application/json",
        "x-cron-key": key,
        "User-Agent": "mf-cn-probe",
    })
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.load(r)


def run_once(base: str, key: str, workers: int, rounds: int, dry: bool):
    d = fetch_e2e(base)
    usable = [n for n in d.get("nodes", []) if n.get("usable")]
    # 去重（同 host:port 只测一次）
    seen, targets = set(), []
    for n in usable:
        k = (n["host"], int(n["port"]))
        if k not in seen:
            seen.add(k)
            targets.append({"host": n["host"], "port": int(n["port"])})
    print(f"线上实测 {d.get('generated_at')}：可用 {len(usable)} 个，去重后探测 {len(targets)} 个 …", flush=True)
    t0 = time.time()
    items = probe_all(targets, workers, rounds)
    ok = [x for x in items if x.get("cn_ms") is not None]
    ms_list = sorted(x["cn_ms"] for x in ok)
    med = ms_list[len(ms_list) // 2] if ms_list else None
    print(f"探测完成：{len(ok)}/{len(items)} 个国内 TCP 可达，中位 {med}ms，最快 {ms_list[0] if ms_list else None}ms，耗时 {time.time()-t0:.0f}s", flush=True)
    if dry:
        for x in sorted(items, key=lambda z: (z["cn_ms"] is None, z["cn_ms"] or 9e9))[:10]:
            print("  ", x)
        return {"items": items, "generated_at": d.get("generated_at")}
    res = upload(base, key, items)
    print("已上传 /api/cn-probe：", res, flush=True)
    return {"items": items, "generated_at": d.get("generated_at"), "upload": res}


def main():
    ap = argparse.ArgumentParser(description="中国方向参考延迟探测（本机 TCP 握手 → 节点）")
    ap.add_argument("--base", default=DEFAULT_URL, help="站点地址")
    ap.add_argument("--key", default="", help="上传鉴权 key（默认读 scripts/.env 的 GITHUB_PAT 或环境变量）")
    ap.add_argument("--workers", type=int, default=24)
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--dry", action="store_true", help="只探测不上传")
    ap.add_argument("--daemon", action="store_true", help="常驻：轮询线上 e2e.json，有新一批就探测")
    ap.add_argument("--interval", type=int, default=60, help="daemon 轮询间隔（秒）")
    ap.add_argument("--out", default="", help="把结果另存为本地 JSON（可选）")
    args = ap.parse_args()

    env = load_env()
    key = args.key or env.get("GITHUB_PAT") or os.environ.get("GITHUB_PAT", "")

    if not args.daemon:
        if not args.dry and not key:
            print("缺少上传 key：请在 scripts/.env 写 GITHUB_PAT=... 或 --key 传入")
            sys.exit(2)
        res = run_once(args.base, key, args.workers, args.rounds, args.dry)
        if args.out:
            with io.open(args.out, "w", encoding="utf-8") as f:
                json.dump(res, f, ensure_ascii=False, indent=1)
        return

    print("守护模式：每", args.interval, "秒检查一次线上 e2e.json（generated_at 变化就重新探测）", flush=True)
    last = ""
    while True:
        try:
            cur = fetch_e2e(args.base).get("generated_at") or ""
            if cur and cur != last:
                run_once(args.base, key, args.workers, args.rounds, False)
                last = cur
        except Exception as e:
            print("轮询失败（忽略）：", type(e).__name__, str(e)[:100], flush=True)
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
