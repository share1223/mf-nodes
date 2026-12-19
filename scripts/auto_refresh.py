#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
mf-nodes 端到端自动重测守护脚本
--------------------------------
循环执行：抓候选 → sing-box 端到端实测 → 写 public/e2e.json → wrangler deploy → 休眠。
单轮失败不影响后续轮次；每轮日志落盘 scripts/auto_refresh.log。

用法：
  python scripts/auto_refresh.py                      # 常驻，每 30 分钟一轮
  python scripts/auto_refresh.py --interval 15        # 每 15 分钟
  python scripts/auto_refresh.py --once               # 只跑一轮（调试 / CI 用）
  python scripts/auto_refresh.py --skip-deploy        # 只更新 e2e.json，不部署
  python scripts/auto_refresh.py --limit 30 --workers 8

凭证：读 scripts/.env（KEY=VALUE），需 CLOUDFLARE_API_TOKEN 与 CLOUDFLARE_ACCOUNT_ID。
      未配置时回退到 /tmp/cf_token.txt + 默认 account id。
"""
from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import time
import traceback
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)

import singbox_check as S  # noqa: E402

ENV_PATH = os.path.join(HERE, ".env")
LOG_PATH = os.path.join(HERE, "auto_refresh.log")
DEFAULT_ACCOUNT = "a6589c23ec97b3140732c8789edb1aeb"
NPX_WRANGLER = ["npx", "--yes", "wrangler@latest", "deploy"]


def log(msg: str) -> None:
    line = f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)
    try:
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def load_env() -> dict:
    env = {}
    if os.path.exists(ENV_PATH):
        with open(ENV_PATH, encoding="utf-8") as f:
            for raw in f:
                raw = raw.strip()
                if not raw or raw.startswith("#") or "=" not in raw:
                    continue
                k, v = raw.split("=", 1)
                env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def get_credentials() -> tuple[str | None, str]:
    env = load_env()
    token = env.get("CLOUDFLARE_API_TOKEN") or os.environ.get("CLOUDFLARE_API_TOKEN")
    account = env.get("CLOUDFLARE_ACCOUNT_ID") or os.environ.get("CLOUDFLARE_ACCOUNT_ID") or DEFAULT_ACCOUNT
    if not token and os.path.exists("/tmp/cf_token.txt"):
        try:
            token = open("/tmp/cf_token.txt", encoding="utf-8").read().strip()
        except OSError:
            pass
    return token, account


def deploy(account: str, token: str) -> bool:
    child_env = os.environ.copy()
    child_env["CLOUDFLARE_API_TOKEN"] = token
    child_env["CLOUDFLARE_ACCOUNT_ID"] = account
    # Windows 下 npx 是 .CMD shim，Python subprocess 直接调名字会 WinError 2 → 解析全路径
    npx = shutil.which("npx") or shutil.which("npx.cmd")
    if not npx:
        log("  未找到 npx，无法部署（请确认 Node.js 已安装并加入 PATH）")
        return False
    cmd = [npx, "--yes", "wrangler@latest", "deploy"]
    log("  wrangler deploy 开始…")
    try:
        proc = subprocess.run(
            cmd, cwd=ROOT, env=child_env,
            capture_output=True, text=True, timeout=240,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        tail = (proc.stdout or "")[-700:]
        if proc.returncode == 0:
            log("  wrangler deploy 成功")
            return True
        log(f"  wrangler deploy 失败(code={proc.returncode}): {tail}")
        return False
    except subprocess.TimeoutExpired:
        log("  wrangler deploy 超时(240s)")
        return False
    except Exception as e:  # noqa: BLE001
        log(f"  wrangler deploy 异常: {e}")
        return False


def run_once(args) -> bool:
    log(f"=== 开始一轮端到端重测 (limit={args.limit}, workers={args.workers}) ===")
    nodes, nsrc, nok = S.load_nodes(args.cache, args.origin)
    log(f"  候选池 {len(nodes)} 个节点（源 {nok}/{nsrc}）")
    if not nodes:
        log("  候选池为空，跳过本轮")
        return False
    results = S.run_checks(args.singbox, nodes, args.limit, args.workers)
    data = S.write_report(nodes, results, nok, args.out)
    S.write_web_data(data, args.web_out)
    usable = data["usable"]
    log(f"  端到端结果：{usable}/{data['tested']} 可用 → {args.web_out}")
    if not args.no_report and usable:
        S.report_to_worker(data)
    if not args.skip_deploy:
        token, account = get_credentials()
        if not token:
            log("  未找到 CF token（请在 scripts/.env 配置 CLOUDFLARE_API_TOKEN），本轮跳过部署")
        else:
            deploy(account, token)
    log(f"=== 本轮完成：{usable} 个端到端可用 ===")
    return usable > 0


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--singbox", default=S.DEFAULT_SINGBOX)
    ap.add_argument("--limit", type=int, default=30)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--interval", type=int, default=30, help="每轮休眠分钟数（默认 30）")
    ap.add_argument("--once", action="store_true", help="只跑一轮后退出")
    ap.add_argument("--skip-deploy", action="store_true", help="只更新 e2e.json 不部署")
    ap.add_argument("--no-report", action="store_true", help="不回传给 worker")
    ap.add_argument("--cache", default=os.path.join(ROOT, "_sb_test_out.cache.json"), help="复用节点缓存")
    ap.add_argument("--origin", default="worker", choices=["worker", "github"])
    ap.add_argument("--out", default=os.path.join(ROOT, "_sb_auto.json"))
    ap.add_argument("--web-out", default=os.path.join(ROOT, "public", "e2e.json"))
    args = ap.parse_args()

    if not os.path.exists(args.singbox):
        log(f"找不到 sing-box: {args.singbox}")
        sys.exit(2)

    if args.once:
        ok = False
        try:
            ok = run_once(args)
        except Exception:  # noqa: BLE001
            log("本轮异常：\n" + traceback.format_exc()[-1200:])
        sys.exit(0 if ok else 1)

    log(f"自动重测守护启动：每 {args.interval} 分钟一轮；日志 {LOG_PATH}")
    round_no = 0
    while True:
        round_no += 1
        try:
            run_once(args)
        except KeyboardInterrupt:
            log("收到中断，退出")
            break
        except Exception:  # noqa: BLE001
            log(f"第 {round_no} 轮异常（不影响后续）：\n" + traceback.format_exc()[-1200:])
        log(f"休眠 {args.interval} 分钟…")
        try:
            time.sleep(args.interval * 60)
        except KeyboardInterrupt:
            log("收到中断，退出")
            break


if __name__ == "__main__":
    main()
