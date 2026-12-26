#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
mf-nodes sing-box 在线检测脚本
--------------------------------
直接抓取 GitHub 公开 VLESS 订阅源 → 用 sing-box 1.14.10 逐节点做真实端到端检测
（经 sing-box 代理访问 Google / YouTube，测延迟 + 测速）→ 输出可用的节点列表。

用法：
  python singbox_check.py                 # 全流程：拉源 → 测速 → 输出结果
  python singbox_check.py --limit 40      # 只测前 40 个候选
  python singbox_check.py --out D:/研究/mf-nodes/out.json
  python singbox_check.py --singbox "D:/研究/vless_test/sing-box-1.14.10-windows-amd64/sing-box.exe"

依赖：Python 3.10+，requests（标准库之外仅此一个）
输出 JSON 结构见文件末尾 write_report()。
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse

import requests

# ----------------------------------------------------------------------------
# 配置
# ----------------------------------------------------------------------------
# 抓取源清单：优先读同目录 sources.txt（117 个公开源），没有则用内置 fallback
_SRC_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sources.txt")
_FALLBACK_SOURCES = [
    "https://raw.githubusercontent.com/WLget/V2Ray_configs_64/refs/heads/master/ConfigSub_list.txt",
    "https://raw.githubusercontent.com/WLget/V2Ray_configs_64/master/content.txt",
    "https://raw.githubusercontent.com/Au1rxx/free-vpn-subscriptions/main/output/v2ray-base64.txt",
    "https://raw.githubusercontent.com/Au1rxx/free-vpn-subscriptions/main/output/v2ray-base64-stable.txt",
    "https://raw.githubusercontent.com/free-nodes/v2rayfree/main/sub/v2ray.txt",
    "https://vlessnode.github.io/uploads/2026/12/0-20261212.txt",
    "https://vlessnode.github.io/uploads/2026/12/1-20261212.txt",
    "https://vlessnode.github.io/uploads/2026/12/2-20261212.txt",
    "https://vlessnode.github.io/uploads/2026/12/3-20261212.txt",
    "https://vlessnode.github.io/uploads/2026/12/4-20261212.txt",
    "https://raw.githubusercontent.com/nodesradar/nodesradar-en/main/output/v2ray-base64.txt",
    "https://raw.githubusercontent.com/VPNLK-online/VPNLK.online/main/configs/vless-sub.txt",
    "https://raw.githubusercontent.com/awesome-vpn/awesome-vpn/master/vless.txt",
    "https://www.xrayvip.com/free.txt",
]

def load_sources():
    try:
        with open(_SRC_FILE, encoding="utf-8") as f:
            urls = [ln.strip() for ln in f if ln.strip() and not ln.startswith("#")]
        if urls:
            return urls
    except Exception:
        pass
    return list(_FALLBACK_SOURCES)

SOURCES = load_sources()

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
DEFAULT_SINGBOX = r"D:/研究/vless_test/sing-box-1.14.10-windows-amd64/sing-box.exe"
GOOGLE_URL = "https://www.google.com/generate_204"
YOUTUBE_URL = "https://www.youtube.com/"
# X/Twitter：直接测 x.com 网页（用户浏览器实际访问的域名），必须 200 且页面含 X/Twitter 特征才算通
TWITTER_URL = "https://x.com/"
# 测速样本：连续下载多张 YouTube 缩略图（每张约 20KB），累计约 300KB 再算速度，
# 避免单张小图几十毫秒测完、被瞬时抖动带偏；从首字节开始计时（不含握手/首包延迟）。
SPEED_URLS = [
    "https://i.ytimg.com/vi/%s/hqdefault.jpg" % v for v in (
        "7wtfhZwyrcc", "dQw4w9WgXcQ", "9bZkp7q19f0", "kJQP7kiw5Fk", "JGwWNGJdvx8",
        "OPf0YbXqDm0", "fJ9rUzIMcZQ", "hTWKbfoikeg", "CevxZvSJLk8", "YQHsXMglC9A",
        "09R8_2nJtjg", "60ItHLz5WEA", "2Vv-BfVoq4g", "ktvTqknDobU", "e-ORhEE9VVg",
    )
]
SPEED_TARGET = 300_000       # 目标下载量 300KB
SPEED_MAX_SECONDS = 8.0      # 测速窗口上限，避免慢节点拖太久

# 每节点测速时的本地混合代理端口（多 worker 并行时用不同端口）
PORT_BASE = 19100
WORKERS = 8


def _sec_typ(n):
    return (str(n.get('security') or '').lower(), str(n.get('type') or 'tcp').lower())


def _is_tls_ws(n):
    sec, typ = _sec_typ(n)
    return sec == 'tls' or typ in ('ws', 'grpc', 'httpupgrade', 'xhttp')


def _is_reality(n):
    return _sec_typ(n)[0] == 'reality'


def _select_quota(nodes, limit):
    # tested candidate quota: tls/ws at least half, reality at most half
    tls = [n for n in nodes if _is_tls_ws(n) and not _is_reality(n)]
    real = [n for n in nodes if _is_reality(n)]
    seen = {id(n) for n in tls + real}
    other = [n for n in nodes if id(n) not in seen]
    sel = tls[:(limit + 1) // 2] + real[:limit // 2]
    chosen = {id(n) for n in sel}
    for n in other + tls + real:
        if len(sel) >= limit:
            break
        if id(n) not in chosen:
            sel.append(n); chosen.add(id(n))
    return sel[:limit]


def _select_cn(results, total=40):
    # Globalping 500/h, every 30min, 3 locations/node: 40*3*2=240/h
    def sites(r):
        return sum(bool(r.get(k)) for k in ('ok_google', 'ok_youtube', 'ok_twitter'))
    pool = [r for r in results if (r.get('speed_mbps') or 0) >= 0.6 and sites(r) >= 1]
    pool.sort(key=lambda r: (-sites(r), -(r.get('speed_mbps') or 0), r.get('google_ms') or 9999))
    tls = [r for r in pool if _is_tls_ws(r) and not _is_reality(r)]
    real = [r for r in pool if _is_reality(r)]
    seen = {id(r) for r in tls + real}
    other = [r for r in pool if id(r) not in seen]
    sel, port_cnt, net_cnt = [], {}, {}
    def try_add(r):
        if any(r is x for x in sel):
            return False
        host = str(r.get('host') or '')
        parts = host.split('.')
        net = '.'.join(parts[:3]) if len(parts) == 4 and all(p.isdigit() for p in parts) else host
        port = r.get('port')
        if port_cnt.get(port, 0) >= 5 or net_cnt.get(net, 0) >= 2:
            return False
        sel.append(r); port_cnt[port] = port_cnt.get(port, 0) + 1; net_cnt[net] = net_cnt.get(net, 0) + 1
        return True
    for r in tls:
        if sum(1 for x in sel if _is_tls_ws(x)) >= total // 2:
            break
        try_add(r)
    for r in real:
        if len(sel) >= total or sum(1 for x in sel if _is_reality(x)) >= total // 2:
            break
        try_add(r)
    for r in tls + other:
        if len(sel) >= total:
            break
        if not _is_tls_ws(r) and sum(1 for x in sel if not _is_tls_ws(x)) >= sum(1 for x in sel if _is_tls_ws(x)):
            continue
        try_add(r)
    print(f'cn candidates={len(sel)} tls_ws={sum(1 for x in sel if _is_tls_ws(x))} reality={sum(1 for x in sel if _is_reality(x))} pool={len(pool)}', flush=True)
    return sel


def _promote_cn(sb, results, workers=8):
    # cn pass but not 3-site initially: strict retest, must pass 3-site+speed to become usable
    cand = [r for r in results if r.get('cn_tcp_ok') and r.get('cn_sni_ok') is not False and not r.get('usable')]
    if not cand:
        return results
    re = {r.get('uid'): r for r in run_checks(sb, [n for n in (parse_vless(r.get('uri') or '') for r in cand) if n], len(cand), workers)}
    for r in cand:
        rr = re.get(r.get('uid'))
        if rr:
            cn = {k: v for k, v in r.items() if k.startswith('cn_')}
            r.update(rr); r.update(cn)
    print(f'cn promote retest={len(cand)} usable_now={sum(1 for r in cand if r.get("usable"))}', flush=True)
    return results
def _retest_strict(sb, results, workers=8): cand=list({(r.get('host'),r.get('port')):r for r in results if r.get('usable') and (r.get('speed_mbps') or 0)>=1}.values()); cand=list({(r.get('exit_ip') or (r.get('host'),r.get('port'))):r for r in cand}.values()); re={r['uid']:r for r in run_checks(sb,cand,len(cand),workers)} if cand else {}; [r.update({'usable':bool(re.get(r['uid'],{}).get('usable')),'ok_google':bool(re.get(r['uid'],{}).get('ok_google')),'ok_youtube':bool(re.get(r['uid'],{}).get('ok_youtube')),'ok_twitter':bool(re.get(r['uid'],{}).get('ok_twitter')),'google_ms':re.get(r['uid'],{}).get('google_ms'),'youtube_ms':re.get(r['uid'],{}).get('youtube_ms'),'twitter_ms':re.get(r['uid'],{}).get('twitter_ms'),'speed_mbps':min(r.get('speed_mbps') or 0,re.get(r['uid'],{}).get('speed_mbps') or 0),'exit_ip':re.get(r['uid'],{}).get('exit_ip') or r.get('exit_ip')}) for r in cand]; print('strict retest done',flush=True); return results #cand=list({(r.get('host'),r.get('port')):r for r in results if r.get('usable') and (r.get('speed_mbps') or 0)>=1}.values())
        #cand=list({(r.get('exit_ip') or (r.get('host'),r.get('port'))):r for r in cand}.values())
        #re={r['uid']:r for r in run_checks(sb,cand,len(cand),workers)} if cand else {}
     #[r.update({'usable':bool(re.get(r['uid'],{}).get('usable')),'ok_google':bool(re.get(r['uid'],{}).get('ok_google')),'ok_youtube':bool(re.get(r['uid'],{}).get('ok_youtube')),'ok_twitter':bool(re.get(r['uid'],{}).get('ok_twitter')),'google_ms':re.get(r['uid'],{}).get('google_ms'),'youtube_ms':re.get(r['uid'],{}).get('youtube_ms'),'twitter_ms':re.get(r['uid'],{}).get('twitter_ms'),'speed_mbps':min(r.get('speed_mbps') or 0,re.get(r['uid'],{}).get('speed_mbps') or 0),'exit_ip':re.get(r['uid'],{}).get('exit_ip') or r.get('exit_ip')}) for r in cand]
    # strict retest
    #return results


# ----------------------------------------------------------------------------
# 抓源 + 解析
# ----------------------------------------------------------------------------
WORKER_SCAN = "https://mf.share1223.loc.cc/api/scan"


def fetch_from_worker(timeout: int = 90) -> tuple[list[str] | None, int]:
    """优先从 mf.share1223.loc.cc 的 /api/scan 拿候选池（和页面同批节点），失败则返回 None 走 GitHub。"""
    try:
        r = requests.get(WORKER_SCAN, timeout=timeout, headers={"user-agent": UA})
        if r.ok:
            d = r.json()
            if d.get("ok") and d.get("nodes"):
                lines = [n["uri"] for n in d["nodes"] if n.get("uri")]
                return lines, 1
    except Exception:
        pass
    return None, 0


def _fetch_base_sources(timeout: int = 20) -> tuple[list[tuple[str, str]], int]:
    """并行抓取 sources.txt 里的全部源，返回 ([(url, 文本), ...], 成功数)；失败 URL 打印便于排查。"""
    def one(u):
        try:
            r = requests.get(u, headers={"user-agent": UA}, timeout=timeout)
            if r.ok and r.text.strip():
                return u, r.text
        except Exception:
            pass
        return u, None
    pairs, failed = [], []
    with cf.ThreadPoolExecutor(max_workers=24) as ex:
        for u, t in ex.map(one, SOURCES):
            if t is not None:
                pairs.append((u, t))
            else:
                failed.append(u)
    if failed:
        print(f"   抓取失败源 {len(failed)} 个：" + " | ".join(x[:90] for x in failed[:12]), flush=True)
    return pairs, len(pairs)


# ---------------------------------------------------------------------------
# 来源质量统计（借鉴 wzdnzd/aggregator 的「站点质量控制」）：
# 记录每个源的历史 尝试/三平台通/最终快节点 数量，下一轮按质量加权抽样（命中率更高）。
# ---------------------------------------------------------------------------
SRC_STATS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "source_stats.json")


def load_source_stats() -> dict:
    try:
        with open(SRC_STATS_FILE, encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def save_source_stats(stats: dict) -> None:
    try:
        os.makedirs(os.path.dirname(os.path.abspath(SRC_STATS_FILE)), exist_ok=True)
        with open(SRC_STATS_FILE, "w", encoding="utf-8") as f:
            json.dump(stats, f, ensure_ascii=False, sort_keys=True, indent=0)
    except Exception as e:
        print("   来源统计保存失败:", type(e).__name__, flush=True)


def source_weight(stats: dict, url: str) -> float:
    """源权重：fast 记 3 分、三通记 1 分；平滑处理小样本；未知源 1.0。"""
    st = stats.get(url) if url else None
    if not isinstance(st, dict) or not st.get("attempts"):
        return 1.0
    att = max(1, int(st.get("attempts", 0)))
    fast = int(st.get("fast", 0))
    ok3 = int(st.get("ok3", 0))
    score = (fast * 3.0 + ok3 * 1.0 + 0.5) / (att + 2.0)
    return max(0.05, min(6.0, score * 2.0 + 0.3))


def weighted_sample(items: list, k: int, weight_fn, rng) -> list:
    """Efraimidis–Spirakis 加权无放回抽样；k >= len 时原样返回。"""
    if k <= 0:
        return []
    if k >= len(items):
        return list(items)
    keyed = []
    for it in items:
        w = max(1e-6, float(weight_fn(it)))
        keyed.append((rng.random() ** (1.0 / w), it))
    keyed.sort(key=lambda x: x[0], reverse=True)
    return [it for _, it in keyed[:k]]


def decode_maybe_b64(text: str) -> str:
    t = text.strip()
    if not t:
        return ""
    if "://" in t:
        return t
    try:
        import base64
        raw = base64.b64decode(t.replace("\n", "").replace("\r", "") + "=" * (-len(t) % 4))
        s = raw.decode("utf-8", "ignore")
        if "://" in s:
            return s
    except Exception:
        pass
    return t


def parse_vless(uri: str):
    uri = uri.strip()
    if not uri.startswith("vless://"):
        return None
    m = re.match(r"^vless://([^@]+)@([^:/?#]+):(\d+)(.*)$", uri)
    if not m:
        return None
    uid, host, port, rest = m.group(1), m.group(2), int(m.group(3)), m.group(4)
    if not (1 <= port <= 65535):
        return None
    frag, frag_i = "", rest.find("#")
    if frag_i >= 0:
        frag, rest = rest[frag_i + 1:], rest[:frag_i]
    rest = re.sub(r"^[?&]+", "", rest)
    q = {}
    for kv in rest.split("&"):
        if "=" in kv:
            k, v = kv.split("=", 1)
            try:
                q[urllib.parse.unquote(k)] = urllib.parse.unquote(v)
            except Exception:
                pass
    return {
        "uri": uri, "uid": uid, "host": host, "port": port,
        "name": frag or host, "security": q.get("security", ""),
        "type": q.get("type", "tcp"), "sni": q.get("sni", "") or q.get("host", ""),
        "flow": q.get("flow", ""), "pbk": q.get("pbk", ""), "sid": q.get("sid", ""),
        "fp": q.get("fp", ""), "path": q.get("path", "/"),
        "hostParam": q.get("host", ""), "serviceName": q.get("serviceName", ""),
    }


def parse_clash_proxies(txt: str) -> list[dict]:
    """解析 Clash 配置（clash.yaml 常见两种：JSON 体 或 YAML）里的 vless 代理 → 标准节点 dict。

    把 clashes 的 proxies[] vless 条目拼回标准 vless:// URI，再交给 parse_vless 统一解析（保证字段一致）。
    """
    sp = (txt or "").strip()
    if not sp:
        return []
    data = None
    if sp[0] in "{[":
        try:
            data = json.loads(sp)
        except Exception:
            data = None
    if data is None:
        try:
            import yaml  # type: ignore
            data = yaml.safe_load(sp)
        except Exception:
            data = None
    proxies = data.get("proxies") if isinstance(data, dict) else None
    if not isinstance(proxies, list):
        return []
    out = []
    for p in proxies:
        if not isinstance(p, dict) or str(p.get("type", "")).lower() != "vless":
            continue
        try:
            server = str(p.get("server") or "").strip()
            port = int(p.get("port") or 0)
            uid = str(p.get("uuid") or "").strip()
            if not server or not (1 <= port <= 65535) or not uid:
                continue
            net = str(p.get("network") or "tcp")
            ro = p.get("reality-opts") or {}
            pbk = str(ro.get("public-key") or "")
            sid = str(ro.get("short-id") or "")
            tls = bool(p.get("tls"))
            security = "reality" if pbk else ("tls" if tls else "none")
            sni = str(p.get("servername") or p.get("sni") or "").strip()
            fp = str(p.get("client-fingerprint") or "chrome")
            flow = str(p.get("flow") or "")
            path, host_param, service = "", "", ""
            if net == "ws":
                wo = p.get("ws-opts") or {}
                path = str(wo.get("path") or "/")
                hdr = wo.get("headers") or {}
                host_param = str(hdr.get("Host") or hdr.get("host") or "")
            elif net == "grpc":
                go = p.get("grpc-opts") or {}
                service = str(go.get("grpc-service-name") or "")
            elif net == "xhttp":
                xo = p.get("xhttp-opts") or {}
                path = str(xo.get("path") or "")
                host_param = str(xo.get("host") or "")
            q = [("encryption", str(p.get("encryption") or "none") or "none"),
                 ("security", security), ("type", net)]
            if sni:
                q.append(("sni", sni))
            if fp:
                q.append(("fp", fp))
            if flow:
                q.append(("flow", flow))
            if pbk:
                q.append(("pbk", pbk))
            if sid:
                q.append(("sid", sid))
            if path:
                q.append(("path", path))
            if host_param:
                q.append(("host", host_param))
            if service:
                q.append(("serviceName", service))
            if p.get("skip-cert-verify"):
                q.append(("allowInsecure", "1"))
            if p.get("alpn"):
                try:
                    q.append(("alpn", ",".join(p.get("alpn"))))
                except Exception:
                    pass
            qs = urllib.parse.urlencode(q, quote_via=urllib.parse.quote)
            name = str(p.get("name") or server)
            uri = f"vless://{uid}@{server}:{port}?{qs}#" + urllib.parse.quote(name)
            n = parse_vless(uri)
            if n:
                out.append(n)
        except Exception:
            continue
    return out


def fetch_sources(timeout=20):
    pairs, ok = _fetch_base_sources(timeout=timeout)
    try:
        import expand_sources
        extra_pairs, extra_ok = expand_sources.fetch_expanded_pairs()
    except Exception as e:
        print(f"[expand] failed, base sources only: {e}", flush=True)
        return pairs, ok
    print(f"[expand] merged sources ok={ok}+{extra_ok}", flush=True)
    return pairs + extra_pairs, ok + extra_ok


def load_nodes(cache_path: str | None = None, origin: str = "worker") -> tuple[list[dict], int, int]:
    if cache_path and os.path.exists(cache_path):
        d = json.load(open(cache_path, encoding="utf-8"))
        return d["nodes"], d.get("sources_total", 0), d.get("sources_ok", 0)
    if origin == "worker":
        lines, wok = fetch_from_worker()
        if lines:
            nodes = [n for n in (parse_vless(x) for x in lines) if n]
            return nodes, 1, wok
    pairs, ok = fetch_sources()
    seen = {}
    for src_url, raw in pairs:
        txt = decode_maybe_b64(raw)
        for line in txt.splitlines():
            n = parse_vless(line)
            if n:
                k = f'{n["uid"]}|{n["host"]}|{n["port"]}'
                if k not in seen:
                    n["_src"] = src_url
                    seen[k] = n
        # Clash 配置（JSON/YAML 的 proxies[] 里的 vless）也并入
        for n in parse_clash_proxies(txt):
            k = f'{n["uid"]}|{n["host"]}|{n["port"]}'
            if k not in seen:
                n["_src"] = src_url
                seen[k] = n
    nodes = list(seen.values())
    # 排序：TLS/WS 优先（可端到端），其次 reality/tcp，其它靠后；同组内按端口常见度
    def rank(n):
        # 实测: reality/tcp 最稳（服务器 IP 直连），ws (tls/ws) 多为失效的 CDN 节点，排后
        if n["security"] == "reality" and n["type"] in ("tcp", "raw"):
            return 0
        if n["type"] == "ws" and n["security"] in ("tls", "none", ""):
            return 1
        if n["security"] == "tls":
            return 2
        return 3
    nodes.sort(key=lambda n: (rank(n), 0 if n["port"] in (443, 8443, 2053, 2083, 2087, 2096, 52014) else 1, n["host"]))
    return nodes, len(pairs), ok


PREV_E2E_URL = "https://mf.share1223.loc.cc/api/nodes"


def _prev_nodes_from(d: dict) -> list[dict]:
    nodes = []
    for n in d.get("nodes", []):
        if n.get("usable") and n.get("uri"):
            p = parse_vless(n["uri"])
            if p:
                nodes.append(p)
    return nodes


def load_previous_usable(timeout: int = 20) -> list[dict]:
    """读取上一批仍可用的节点，作为本轮候选（保留还活着的旧节点）。

    1) 优先读仓库里的 data/e2e.json —— 云端 workflow 每轮会把最新结果 commit 回仓库，
       checkout 里就是上一轮的最新数据（不依赖线上接口鉴权）；
    2) 回退：线上 /api/nodes（带 x-cron-key 时免登录）。
    都不可用则返回空列表，不影响本轮正常抓源。
    """
    local = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "e2e.json")
    try:
        if os.path.exists(local):
            with open(local, encoding="utf-8") as f:
                d = json.load(f)
            nodes = _prev_nodes_from(d)
            if nodes:
                return nodes
    except Exception as e:
        print(f"   读取本地上一批节点失败（改走线上）：{type(e).__name__}")
    # 本轮若因 Globalping 故障写了 0 节点，从 git 历史找回最近一批可用节点，避免断档
    try:
        repo_dir = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
        import subprocess as _sp
        out = _sp.run(["git", "-C", repo_dir, "log", "-n", "8", "--format=%H", "--", "data/e2e.json"],
                      capture_output=True, text=True, timeout=20)
        for sha in [x.strip() for x in out.stdout.splitlines() if x.strip()]:
            r = _sp.run(["git", "-C", repo_dir, "show", f"{sha}:data/e2e.json"],
                        capture_output=True, text=True, timeout=20)
            if r.returncode == 0 and r.stdout.strip():
                try:
                    nodes = _prev_nodes_from(json.loads(r.stdout))
                    if nodes:
                        print(f"   从 git 历史 {sha[:8]} 找回上一批可用节点 {len(nodes)} 个")
                        return nodes
                except Exception:
                    pass
    except Exception:
        pass
    try:
        headers = {"User-Agent": UA}
        k = os.environ.get("NODES_KEY") or ""
        if k:
            headers["x-cron-key"] = k
        r = requests.get(PREV_E2E_URL, params={"t": int(time.time())},
                         headers=headers, timeout=timeout)
        if r.status_code == 401:
            print("   线上 /api/nodes 需要登录（401），跳过保留旧节点")
            return []
        return _prev_nodes_from(r.json())
    except Exception as e:
        print(f"   读取上一批可用节点失败（忽略）：{type(e).__name__}")
        return []


def merge_previous(nodes: list[dict], previous: list[dict]) -> list[dict]:
    """把上一批可用节点标记为 _prev 并排在候选池最前（优先重测），其余新节点在后。

    注意：上一批节点通常也会被本轮源重新抓到（同一批源），所以不能只按"不在 nodes 里"才标记；
    凡是 host/port/uid 命中上一批的，一律视为旧节点（_prev=True），否则会被当成新节点随机打散。
    """
    if not previous:
        return nodes
    def key(n):
        return f'{n["uid"]}|{n["host"]}|{n["port"]}'
    prev_keys = {key(n) for n in previous}
    kept, fresh, seen = [], [], set()
    for n in nodes:
        k = key(n)
        if k in prev_keys:
            if k not in seen:
                seen.add(k)
                kept.append({**n, "_prev": True})
        else:
            fresh.append(n)
    for n in previous:
        k = key(n)
        if k not in seen:
            seen.add(k)
            kept.append({**n, "_prev": True})
    return kept + fresh


# ----------------------------------------------------------------------------
# sing-box 配置生成
# ----------------------------------------------------------------------------
def q(uri: str, key: str) -> str:
    m = re.search(r"[?&]" + key + r"=([^&#]+)", uri)
    return urllib.parse.unquote(m.group(1)) if m else ""


def build_singbox_config(node: dict, mixed_port: int) -> dict:
    """把一个 vless 节点变成 sing-box 1.14 可用的出站配置 + 本地 mixed 入站。"""
    uri = node["uri"]
    security = node.get("security", "")
    net = node.get("type", "tcp")
    sni = node.get("sni", "") or q(uri, "sni") or node["host"]
    fp = node.get("fp") or q(uri, "fp") or "chrome"

    out = {
        "tag": "proxy", "type": "vless",
        "server": node["host"], "server_port": node["port"], "uuid": node["uid"],
    }
    flow = q(uri, "flow") or node.get("flow", "")
    if flow and net in ("tcp", "raw", ""):
        # xtls-rprx-vision 只能配 tcp/raw；ws/httpupgrade/grpc 等传输层带 flow 会初始化失败
        out["flow"] = flow

    if security == "reality":
        out["tls"] = {
            "enabled": True, "server_name": sni,
            "utls": {"enabled": True, "fingerprint": fp},
            "reality": {"enabled": True, "public_key": q(uri, "pbk") or node.get("pbk", ""),
                        "short_id": q(uri, "sid") or node.get("sid", "")},
        }
    elif security == "tls":
        out["tls"] = {"enabled": True, "server_name": sni, "utls": {"enabled": True, "fingerprint": fp}}

    path = q(uri, "path") or "/"
    host = q(uri, "host")
    if net == "ws":
        h = {"Host": host or sni}
        t = {"type": "ws", "path": path}
        if h:
            t["headers"] = h
        out["transport"] = t
    elif net == "grpc":
        out["transport"] = {"type": "grpc", "service_name": q(uri, "serviceName") or ""}
    elif net == "httpupgrade":
        t = {"type": "httpupgrade", "path": path}
        if host:
            t["headers"] = {"Host": host}
        out["transport"] = t

    return {
        "log": {"level": "error"},
        "inbounds": [{"type": "mixed", "tag": "in", "listen": "127.0.0.1", "listen_port": mixed_port}],
        "outbounds": [out],
        "route": {"rules": [{"inbound": ["in"], "outbound": "proxy"}], "final": "proxy"},
    }


# ----------------------------------------------------------------------------
# 检测
# ----------------------------------------------------------------------------
def port_free(port: int) -> bool:
    s = socket.socket()
    try:
        s.bind(("127.0.0.1", port))
        return True
    except OSError:
        return False
    finally:
        s.close()


def test_node(sb: str, node: dict, mixed_port: int, tmpdir: str, timeout: float = 9) -> dict:
    """用 sing-box 起一个本地代理，走代理测 Google、YouTube、X/Twitter、测速。"""
    res = {
        "ok_google": False, "ok_youtube": False, "ok_twitter": False,
        "google_ms": None, "youtube_ms": None, "twitter_ms": None,
        "speed_mbps": None, "exit_ip": None, "err": "",
    }
    cfg = build_singbox_config(node, mixed_port)
    cfg_path = os.path.join(tmpdir, f"cfg_{mixed_port}.json")
    log_path = os.path.join(tmpdir, f"log_{mixed_port}.txt")
    with open(cfg_path, "w", encoding="utf-8") as f:
        json.dump(cfg, f)
    lf = open(log_path, "w", encoding="utf-8")
    proc = subprocess.Popen([sb, "run", "-c", cfg_path], stdout=lf, stderr=lf,
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    try:
        # 等本机端口就绪
        ready = False
        for _ in range(50):
            time.sleep(0.1)
            try:
                s = socket.create_connection(("127.0.0.1", mixed_port), timeout=0.25)
                s.close()
                ready = True
                break
            except OSError:
                continue
        if not ready:
            res["err"] = "sing-box inbound not ready"
            return res
        prox = {"http": f"http://127.0.0.1:{mixed_port}", "https": f"http://127.0.0.1:{mixed_port}"}
        verify = os.environ.get("SB_VERIFY_TLS", "0") == "1"
        # Google
        t0 = time.time()
        try:
            r = requests.get(GOOGLE_URL, proxies=prox, timeout=timeout, verify=verify)
            res["google_ms"] = round((time.time() - t0) * 1000)
            res["ok_google"] = r.status_code == 204 or (r.status_code == 200 and len(r.content) == 0)
        except Exception as e:
            res["err"] += "g:" + type(e).__name__
        # YouTube
        if res["ok_google"]:
            t0 = time.time()
            try:
                r = requests.get(YOUTUBE_URL, proxies=prox, timeout=timeout, verify=verify,
                                 headers={"user-agent": UA}, allow_redirects=True)
                res["youtube_ms"] = round((time.time() - t0) * 1000)
                body = r.text[:3000].lower()
                res["ok_youtube"] = r.status_code == 200 and ("youtube" in body or "yt" in body)
            except Exception as e:
                res["err"] += " y:" + type(e).__name__
        # X / Twitter（在 YouTube 通过后再测；必须 x.com 网页返回 200 且页面含 X/Twitter 特征才算通）
        if res["ok_youtube"]:
            t0 = time.time()
            try:
                r = requests.get(TWITTER_URL, proxies=prox, timeout=timeout, verify=verify,
                                 headers={"user-agent": UA}, allow_redirects=True)
                body = r.text[:20000].lower()
                home_ok = (r.status_code == 200 and ("twitter" in body or "x.com" in body)
                           and ("<html" in body or "<!doctype" in body)
                           and "just a moment" not in body and "attention required" not in body)
                # X login/app needs api.x.com + abs.twimg.com, home 200 alone is fake-alive
                api_ok = abs_ok = False
                try:
                    ra = requests.get("https://api.x.com/1.1/help/configuration.json", proxies=prox, timeout=timeout, verify=verify, headers={"user-agent": UA})
                    api_ok = 200 <= ra.status_code < 500  # any HTTP reply proves api.x.com reachable via node (410/401 ok); blocked = exception/timeout
                except Exception:
                    pass
                try:
                    rb = requests.get("https://abs.twimg.com/favicons/twitter.3.ico", proxies=prox, timeout=timeout, verify=verify, headers={"user-agent": UA})
                    abs_ok = rb.status_code == 200 and len(rb.content) > 100
                except Exception:
                    pass
                res["twitter_ms"] = round((time.time() - t0) * 1000)
                res["ok_twitter"] = bool(home_ok and api_ok and abs_ok)
            except Exception as e:
                res["err"] += " t:" + type(e).__name__
        # 出口 IP
        if res["ok_youtube"]:
            try:
                r = requests.get("https://api.ipify.org?format=json", proxies=prox, timeout=timeout, verify=verify)
                res["exit_ip"] = r.json().get("ip")
            except Exception:
                pass
            # 测速：流式连续下载约 300KB（多张缩略图），从首字节起计时，最多 8 秒窗口
            try:
                t_first = None
                deadline = None
                total = 0
                for su in SPEED_URLS:
                    if deadline is not None and time.time() >= deadline:
                        break
                    try:
                        r = requests.get(su, proxies=prox, timeout=timeout + 3, verify=verify,
                                         headers={"user-agent": UA}, stream=True)
                        if r.status_code != 200:
                            r.close()
                            continue
                        for chunk in r.iter_content(16384):
                            if not chunk:
                                continue
                            now = time.time()
                            if t_first is None:
                                t_first = now
                                deadline = now + SPEED_MAX_SECONDS
                            total += len(chunk)
                            if total >= SPEED_TARGET or now >= deadline:
                                break
                        r.close()
                    except Exception:
                        break
                    if total >= SPEED_TARGET or (deadline is not None and time.time() >= deadline):
                        break
                if t_first and total >= 50_000:
                    dt = time.time() - t_first
                    if dt > 0:
                        res["speed_mbps"] = round(total * 8 / dt / 1e6, 2)
            except Exception:
                pass
    finally:
        try:
            proc.terminate()
            proc.wait(timeout=2)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass
        lf.close()
        try:
            os.remove(cfg_path)
            os.remove(log_path)
        except OSError:
            pass
    return res


def run_checks(sb: str, nodes: list[dict], limit: int, workers: int) -> list[dict]:
    tmpdir = tempfile.mkdtemp(prefix="mf_sb_")
    cand = _select_quota(nodes, limit) if limit else nodes
    results: list[dict] = []
    lock = threading.Lock()
    port_slots = list(range(PORT_BASE, PORT_BASE + workers))
    slot_q = list(port_slots)

    def work(n):
        with lock:
            port = slot_q.pop() if slot_q else None
        if port is None:
            return None
        try:
            r = test_node(sb, n, port, tmpdir)
        finally:
            with lock:
                slot_q.append(port)
        rec = {**{k: n[k] for k in ("uri", "uid", "host", "port", "name", "security", "type", "sni", "flow")}, **r}
        rec["_src"] = n.get("_src", "")
        rec["_prev"] = bool(n.get("_prev"))   # True = 上一批保留下来的旧节点
        rec["usable"] = bool(r["ok_google"] and r["ok_youtube"] and r["ok_twitter"])
        return rec

    t0 = time.time()
    with cf.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(work, n): n for n in cand}
        done = 0
        for fut in cf.as_completed(futs):
            rec = fut.result()
            done += 1
            if rec:
                results.append(rec)
            print(f"[{done}/{len(cand)}] " + (f"{'OK ' if rec and rec['usable'] else '-- '} "
                  f"{rec['host']}:{rec['port']} g={rec.get('google_ms')} y={rec.get('youtube_ms')} "
                  f"t={rec.get('twitter_ms')} spd={rec.get('speed_mbps')} {rec['security']}/{rec['type']}" if rec else "skip"), flush=True)
    results.sort(key=lambda r: (0 if r["usable"] else 1,
                                (r.get("youtube_ms") or 9e9) + (r.get("google_ms") or 9e9)))
    print(f"检测完成：{len(results)} 个节点，{sum(1 for r in results if r['usable'])} 个 Google+YouTube+Twitter 均可用，耗时 {time.time()-t0:.0f}s", flush=True)
    return results


# ----------------------------------------------------------------------------
# 输出
# ----------------------------------------------------------------------------
def write_report(nodes: list[dict], results: list[dict], sources_ok: int, out: str):
    usable = [r for r in results if r["usable"]]
    data = {
        "ok": True,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "sources_ok": sources_ok,
        "total_fetched": len(nodes),
        "tested": len(results),
        "usable": len(usable),
        "nodes": results,
        "usable_nodes": usable,
        "links": [r["uri"] for r in usable],
    }
    os.makedirs(os.path.dirname(os.path.abspath(out)), exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    print(f"已写出 {out}（usable={len(usable)}）")
    return data


def normalize_client_uri(uri: str, label: str) -> str:
    """把 vless:// 规范化成手机客户端（v2rayNG/Shadowrocket 等）可稳定导入的标准 URI。

    修复扫码导入后不能访问的问题：
      - ?& 异常前缀 -> 标准 ?
      - fp=random 等 -> 统一 chrome（Reality 客户端广泛支持）
      - Reality+tcp 下多余的 host/path -> 清理（避免误判为 HTTP 伪装）
      - 补 encryption=none（VLESS 规范）
      - 确保 Reality 必需字段 sni/pbk/sid 存在
    """
    m = re.match(r"^vless://([^@]+)@([^:/?#]+):(\d+)(.*)$", uri)
    if not m:
        return uri.split("#", 1)[0] + "#" + label
    uid, host, port, rest = m.group(1), m.group(2), int(m.group(3)), m.group(4)
    hi = rest.find("#")
    if hi >= 0:
        rest = rest[:hi]
    rest = re.sub(r"^[?&]+", "", rest)
    q = {}
    for kv in rest.split("&"):
        if "=" in kv:
            k, v = kv.split("=", 1)
            q[urllib.parse.unquote(k)] = urllib.parse.unquote(v)
    security = q.get("security", "")
    net = q.get("type", "tcp") or "tcp"
    sni = q.get("sni") or q.get("host") or host
    out = {"encryption": "none", "security": security, "type": net}
    if security == "reality":
        # xtls-rprx-vision 只能配 tcp/raw 传输；reality+ws/httpupgrade/grpc 时不得注入 flow（否则客户端报
        # "vision: not a valid supported TLS connection: *v2raywebsocket.WebsocketConn" 直接不能用）
        if net in ("tcp", "raw", ""):
            out["flow"] = q.get("flow") or "xtls-rprx-vision"
        out["sni"] = sni
        out["fp"] = "chrome"          # 客户端兼容：不用 random
        if q.get("pbk"):
            out["pbk"] = q["pbk"]
        if q.get("sid"):
            out["sid"] = q["sid"]
    elif security == "tls":
        out["sni"] = sni
        out["fp"] = q.get("fp") or "chrome"
        if q.get("alpn"):
            out["alpn"] = q["alpn"]
    if net in ("ws", "httpupgrade", "h2"):
        out["path"] = q.get("path") or "/"
        if q.get("host"):
            out["host"] = q["host"]
    elif net == "grpc" and q.get("serviceName"):
        out["serviceName"] = q["serviceName"]
    order = ["encryption", "flow", "security", "type", "sni", "fp", "pbk", "sid",
             "alpn", "path", "host", "serviceName"]
    query = "&".join(f"{k}={urllib.parse.quote(str(out[k]), safe='')}" for k in order if k in out)
    return f"vless://{uid}@{host}:{port}?{query}#{urllib.parse.quote(label)}"


GLOBALPING_API = "https://api.globalping.io/v1/measurements"


def globalping_cn_probe(nodes: list[dict], per_node: int = 1, workers: int = 8,
                        timeout: float = 30) -> dict:
    """线上「国内方向」检测：用 Globalping 的中国大陆 probe 对节点 host 做 ICMP ping。

    完全云端执行（GitHub Actions 里调用 Globalping 公共 API，匿名限额 250 tests/hour、50 probes/测量），
    不依赖本机。返回 {"host:port": 最低 RTT 毫秒}；限速/超时/无大陆 probe 返回已得部分。
    """
    if not nodes:
        return {}
    import concurrent.futures as _cf
    headers = {"Content-Type": "application/json", "Accept": "application/json",
               "User-Agent": "mf-nodes-cn-probe"}

    def one(n):
        key = f'{n["host"]}:{n["port"]}'
        try:
            body = {
                "type": "ping",
                "target": n["host"],
                "locations": [{"magic": "China"}],
                "limit": per_node,
                "measurementOptions": {"packets": 2},
            }
            r = requests.post(GLOBALPING_API, json=body, headers=headers, timeout=15)
            if r.status_code == 429:
                return key, None, "429"
            if r.status_code not in (200, 202):
                return key, None, f"http{r.status_code}"
            mid = (r.json() or {}).get("id")
            if not mid:
                return key, None, "no-id"
            # 轮询结果（measurement 是异步的）
            t0 = time.time()
            vals = []
            while time.time() - t0 < timeout:
                time.sleep(1.2)
                q = requests.get(f'{GLOBALPING_API}/{mid}', headers=headers, timeout=15)
                if q.status_code != 200:
                    continue
                m = q.json() or {}
                if m.get("status") == "in-progress":
                    continue
                for item in m.get("results") or []:
                    res = item.get("result") or {}
                    st = res.get("status")
                    if st and st != "finished":
                        continue
                    stats = res.get("stats") or {}
                    avg = stats.get("avg")
                    if isinstance(avg, (int, float)):
                        vals.append(float(avg))
                    else:
                        # 有些版本没有 stats，从 timings 兜底
                        tm = res.get("timings") or {}
                        t = tm.get("total") or tm.get("rtt")
                        if isinstance(t, (int, float)):
                            vals.append(float(t))
                break
            if vals:
                return key, round(min(vals), 1), ""
            return key, None, "no-valid"
        except Exception as e:
            return key, None, type(e).__name__

    out = {}
    errs = {}
    with _cf.ThreadPoolExecutor(max_workers=workers) as ex:
        for key, ms, err in ex.map(one, nodes):
            if ms is not None:
                out[key] = ms
            if err:
                errs[err] = errs.get(err, 0) + 1
    if errs:
        print("   Globalping 未得结果原因统计：", errs, flush=True)
    return out


def _gp_http_probe(host: str, port: int, proto: str = "HTTPS", timeout: float = 40):
    """Globalping 中国大陆 probe 对 host:port 做一次 HTTP(S) 探测。

    返回 (tcp_ok, tls_ok, detail, err, tcp_ms)：
      - tcp_ok=True  ：TCP 三次握手完成（timings.tcp 有值，或请求 finished）；
      - tls_ok=True  ：TLS 握手也完成（timings.tls 有值，或请求 finished）；
      - tcp_ok=False ：TCP 阶段超时/被重置（"timed out while establishing the TCP connection"）；
      - tcp_ms       ：大陆 probe 到该节点端口的 TCP 握手耗时（毫秒），作为 cn_ms 口径；
      - None         ：限流/接口异常，未知（调用方不得据此剔除节点）。
    """
    headers = {"Content-Type": "application/json", "Accept": "application/json",
               "User-Agent": "mf-nodes-cn-probe"}
    _gp_token = os.environ.get("GLOBALPING_TOKEN", "").strip()
    if _gp_token:
        headers["Authorization"] = f"Bearer {_gp_token}"
    try:
        body = {
            "type": "http", "target": host,
            "locations": [{"magic": "China"}], "limit": 3,
            "measurementOptions": {"protocol": proto, "port": port},
        }
        r = requests.post(GLOBALPING_API, json=body, headers=headers, timeout=15)
        if r.status_code == 429:
            return None, None, "", "429", None, 0
        if r.status_code not in (200, 202):
            return None, None, "", f"http{r.status_code}", None, 0
        mid = (r.json() or {}).get("id")
        if not mid:
            return None, None, "", "no-id", None, 0
        t0 = time.time()
        while time.time() - t0 < timeout:
            time.sleep(1.5)
            q = requests.get(f"{GLOBALPING_API}/{mid}", headers=headers, timeout=15)
            if q.status_code != 200:
                continue
            m = q.json() or {}
            if m.get("status") == "in-progress":
                continue
            results = m.get("results") or []
            if not results:
                return None, None, "", "no-result", None, 0
            tcp_ok = False; cn_probes = 0; tls_probes = 0
            tls_ok = False
            detail = ""
            tcp_ms = None
            probe_fail = False
            for it in results:
                res = it.get("result") or {}
                tm = res.get("timings") or {}
                fsrc = res.get("failureSource") or ""
                detail = f"fs={fsrc} " + (res.get("rawOutput") or "")[:160]
                # Globalping 大陆 probe 自身故障/限流导致测不到 → 视为未知，不能误判成「国内被墙」
                if fsrc in ("probe", "both") and not isinstance(tm.get("tcp"), (int, float)):
                    probe_fail = True
                if isinstance(tm.get("tcp"), (int, float)):
                    tcp_ok = True; cn_probes += 1
                    if tcp_ms is None or float(tm["tcp"]) < tcp_ms:
                        tcp_ms = round(float(tm["tcp"]), 1)
                elif res.get("status") == "finished":
                    tcp_ok = True; cn_probes += 1
                if isinstance(tm.get("tls"), (int, float)) or res.get("status") == "finished":
                    tls_ok = True; tls_probes += 1
            if probe_fail and tcp_ms is None:
                return None, None, detail, "probe-fail", None, cn_probes
            return cn_probes >= 2, tls_probes >= 2, detail, "", tcp_ms, cn_probes
        return None, None, "", "timeout", None, 0
    except Exception as e:
        return None, None, "", type(e).__name__, None, 0


def globalping_cn_reach_probe(nodes: list[dict], workers: int = 10) -> dict:
    """国内可达性二次校验（Globalping 中国大陆 probe）：
      1) tcp_ok：直连节点 host:port 的 TCP 是否真的能从国内建立（ICMP ping 通 ≠ TCP 通，
         GFW 经常只墙端口/TCP 握手，ping 照样有延迟）；
      2) sni_ok：security=tls 且 SNI 是域名时不等于节点 host 的节点，再探测该 SNI 域名:port 的 TLS 握手
         是否完成（timings.tls 有值才算；timings.tcp 有值但 tls 为空 = TCP 通、TLS 被 RST，比如
         workers.dev 这类被 SNI 阻断的域名——境外检测全通、国内客户端必失败）。
    返回 {"host:port": {"tcp_ok": True/False/None, "sni_ok": True/False/None}}；None 表示未知（不剔除）。
    """
    if not nodes:
        return {}
    import concurrent.futures as _cf

    def one(n):
        key = f'{n["host"]}:{n["port"]}'
        out = {"tcp_ok": None, "sni_ok": None, "tcp_ms": None}
        tcp_ok, _tls_ok, detail, err, tcp_ms, cn_probes = _gp_http_probe(n["host"], int(n["port"]), "HTTPS")
        out["tcp_ok"] = tcp_ok; out["cn_probes"] = cn_probes
        out["tcp_ms"] = tcp_ms if tcp_ok else None
        if tcp_ok is False:
            out["_detail"] = detail
            out["_err"] = err
            return key, out
            # SNI 域名视角：仅对 tls 且 sni 是与 host 不同的域名做（必须 TLS 握手完成才算通）
            uri = n.get("uri", "")
            sni = q(uri, "sni") or n.get("sni") or ""
            sec = n.get("security", ""); out["sni_ok"] = _tls_ok if sec == "tls" else None
            if sec == "tls" and sni and sni != n["host"] and not re.match(r"^\d+\.\d+\.\d+\.\d+$", sni):
                _sni_tcp, sni_tls, sdetail, serr, _sni_ms, _sni_probes = _gp_http_probe(sni, int(n["port"]), "HTTPS")
                out["sni_ok"] = sni_tls if sni_tls is not None else out["sni_ok"]
                if sni_tls is False:
                    out["_sni_detail"] = sdetail
                    out["_sni_err"] = serr
              
                  
        return key, out

    res = {}
    errs = {}
    with _cf.ThreadPoolExecutor(max_workers=workers) as ex:
        for key, v in ex.map(one, nodes):
            res[key] = v
            if v.get("_err"):
                errs[v["_err"]] = errs.get(v["_err"], 0) + 1
            if v.get("_sni_err"):
                errs[v["_sni_err"]] = errs.get(v["_sni_err"], 0) + 1
    if errs:
        print("   国内 TCP/TLS 探测未得结果原因统计：", errs, flush=True)
    return res


def load_cn_history_cache(max_commits: int = 15) -> dict:
    """收集 host:port -> cn_ms 作为 Globalping 失败兜底：当前 data/e2e.json + 近期 git 历史版本。"""
    cache = {}
    repo_dir = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
    def feed(d):
        try:
            for n in (d.get("nodes") or []):
                v = n.get("cn_ms")
                if isinstance(v, (int, float)) and v == v:
                    cache.setdefault(f'{n.get("host")}:{n.get("port")}', v)
        except Exception:
            pass
    try:
        with open(os.path.join(repo_dir, "data", "e2e.json"), encoding="utf-8") as f:
            feed(json.load(f))
    except Exception:
        pass
    try:
        import subprocess as _sp
        out = _sp.run(["git", "-C", repo_dir, "log", "-n", str(max_commits), "--format=%H", "--", "data/e2e.json"],
                      capture_output=True, text=True, timeout=25)
        for sha in [x.strip() for x in out.stdout.splitlines() if x.strip()]:
            r = _sp.run(["git", "-C", repo_dir, "show", f"{sha}:data/e2e.json"], capture_output=True, text=True, timeout=25)
            if r.returncode == 0 and r.stdout.strip():
                try:
                    feed(json.loads(r.stdout))
                except Exception:
                    pass
    except Exception:
        pass
    return cache


def write_web_data(data: dict, path: str = r"D:/研究/mf-nodes/data/e2e.json") -> str:
    """把端到端检测结果写成前端可直接 fetch 的静态 JSON（随 Workers Assets 部署）。

    可用节点编号 share1223-1 .. share1223-N 的顺序：
      1) 按国内延迟（cn_ms，Globalping 大陆 probe 实测）升序 —— 国内延迟最低的排第一；
      2) 国内不可达（cn_ms 为空）的排最后；
      3) 国内延迟相同：本轮新节点优先于上一批旧节点，再按速度降序、host 稳定排序。
    筛选门槛（全部满足才进入 usable）：
      1) Google + YouTube + X(Twitter) 三者全通；
      2) 有国内延迟 cn_ms（Globalping 大陆 probe 实测到）；
      3) 有速度 speed_mbps（测速成功）；
      4) **快**：speed_mbps >= FAST_SPEED_MIN (1.0 Mb/s) 且 cn_ms <= FAST_CN_MAX (300ms)。
         如果一轮严格门槛下 0 个，则自动放宽一档（0.6 / 400ms），仍 0 才退回原口径。
    没有延迟或没有速度的节点直接淘汰（不编号、不展示）。
    并同步改写 vless:// 链接的 fragment，使导出/导入客户端后的备注一致。
    """
    def _has_num(v):
        return isinstance(v, (int, float)) and v == v

    base = [n for n in data["nodes"]
            if n.get("usable") and _has_num(n.get("cn_ms")) and _has_num(n.get("speed_mbps"))]
    # 国内 TCP/TLS 实测不可达（被墙）的节点剔除：只有明确 False 才剔除，None（未探测/限流）保留
    base = [n for n in base if n.get("cn_tcp_ok") and (n.get("cn_probes") or 0) >= 2 and n.get("cn_sni_ok") is not False and n.get("ok_google") and n.get("ok_youtube") and n.get("ok_twitter") and str(n.get("security") or "").lower() in ("tls", "reality") and not any(x in str(n.get("sni") or n.get("server_name") or n.get("host") or "").lower() for x in ("pages.dev", "workers.dev", "trycloudflare")) and (str(n.get("security") or "").lower() != "tls" or n.get("cn_sni_ok") is True) and isinstance(n.get("twitter_ms"), (int, float)) and n["twitter_ms"] <= 1200]
    FAST_SPEED_MIN, FAST_CN_MAX = 0.6, 300.0
    usable = [n for n in base if n["speed_mbps"] >= FAST_SPEED_MIN and n["cn_ms"] <= FAST_CN_MAX]
    if not usable:
        usable = []  # strict only: no 0.6/400 fallback
    if not usable:
        usable = []  # strict only: no base fallback

    def _cn(n):
        v = n.get("cn_ms")
        return v if isinstance(v, (int, float)) else 1e15

    def _spd(n):
        v = n.get("speed_mbps")
        return v if isinstance(v, (int, float)) else 0.0

    def _sort_key(n):
        return (_cn(n), 1 if n.get("_prev") else 0, -_spd(n), n.get("host", ""))

    usable = list({(n.get("exit_ip") or (n.get("host"), n.get("port"))): n for n in sorted(usable, key=lambda x: -(x.get("cn_ms") or 9999))}.values()); usable = list({(n.get("host"), n.get("port")): n for n in usable}.values()); labels = {}; labels = {}
    for i, n in enumerate(sorted(usable, key=_sort_key), 1):
        labels[(n["host"], n["port"])] = "share1223-%d" % i

    nodes = []
    for n in data["nodes"]:
        label = labels.get((n["host"], n["port"]))
        if label:
            # 页面备注 + 导出链接备注统一为 share1223-N，并规范化成客户端可导入的标准 URI
            uri = normalize_client_uri(n.get("uri", ""), label)
            name = label
        else:
            uri = n.get("uri", "")
            name = n.get("name", "")
            try:
                name = urllib.parse.unquote(name)
            except Exception:
                pass
        nodes.append({
            "host": n["host"], "port": n["port"], "name": name,
            "security": n.get("security", ""), "type": n.get("type", ""),
            "uri": uri,
            "ok_google": bool(n.get("ok_google")), "ok_youtube": bool(n.get("ok_youtube")),
            "ok_twitter": bool(n.get("ok_twitter")),
            "speed_mbps": n.get("speed_mbps"), "exit_ip": n.get("exit_ip"),
            "cn_ms": n.get("cn_ms"), "cn_probes": n.get("cn_probes"), "google_ms": n.get("google_ms"), "youtube_ms": n.get("youtube_ms"), "twitter_ms": n.get("twitter_ms"),
            "cn_tcp_ok": n.get("cn_tcp_ok"),
            "cn_sni_ok": n.get("cn_sni_ok"),
            "is_new": not bool(n.get("_prev")),
            "usable": bool(label) and bool(n.get("usable")),
        })
    # 数组本身按备注数字排序：share1223-1、2、3…（不可用节点排最后）
    def _num(node):
        m = re.match(r"share1223-(\d+)$", node.get("name", ""))
        return int(m.group(1)) if m else 10 ** 6

    nodes.sort(key=_num)
    web = {
        "ok": True,
        "generated_at": data["generated_at"],
        "cn_at": data.get("cn_at"),
        "tested": data["tested"],
        "usable": len(usable),
        "nodes": nodes,
    }
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(web, f, ensure_ascii=False, separators=(",", ":"))
    return path


def report_to_worker(data: dict, url: str = "https://mf.share1223.loc.cc/api/singbox") -> bool:
    try:
        r = requests.post(url, json={
            "generated_at": data["generated_at"],
            "tested": data["tested"],
            "usable": data["usable"],
            "nodes": [
                {"host": n["host"], "port": n["port"], "ok_google": n["ok_google"],
                 "ok_youtube": n["ok_youtube"], "ok_twitter": n.get("ok_twitter", True),
                 "google_ms": n.get("google_ms"), "youtube_ms": n.get("youtube_ms"),
                 "twitter_ms": n.get("twitter_ms"),
                 "speed_mbps": n.get("speed_mbps"), "exit_ip": n.get("exit_ip")}
                for n in data["nodes"] if n["ok_google"] and n["ok_youtube"]
            ],
        }, timeout=30)
        return r.ok
    except Exception:
        return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--singbox", default=DEFAULT_SINGBOX)
    ap.add_argument("--limit", type=int, default=30)
    ap.add_argument("--workers", type=int, default=WORKERS)
    ap.add_argument("--out", default=r"D:/研究/mf-nodes/out.json")
    ap.add_argument("--cache", default=None, help="复用上次抓到的节点列表 json（跳过抓源）")
    ap.add_argument("--origin", default="worker", choices=["worker", "github"], help="候选池来源：worker=从 mf 站点 /api/scan 取（默认），github=直接抓公开源")
    ap.add_argument("--no-report", action="store_true", help="不把结果回传给 mf.share1223.loc.cc")
    ap.add_argument("--save-cache", action="store_true", help="把抓到的节点列表存到 out.cache.json 供下次 --cache 复用")
    ap.add_argument("--web-out", default=r"D:/研究/mf-nodes/data/e2e.json", help="前端可直接 fetch 的端到端结果 JSON 路径")
    ap.add_argument("--no-prev", action="store_true", help="不合并上一批在线仍可用的节点（默认会保留还活着的旧节点）")
    ap.add_argument("--no-cn-probe", action="store_true", help="跳过 Globalping 中国方向检测")
    args = ap.parse_args()

    if not os.path.exists(args.singbox):
        print(f"找不到 sing-box: {args.singbox}\n可先下载：https://github.com/SagerNet/sing-box/releases")
        sys.exit(2)
    print("1) 抓取公开订阅源 …")
    nodes, nsrc, nok = load_nodes(args.cache, args.origin)
    print(f"   源站 {nok}/{nsrc} 可用，去重后 {len(nodes)} 个 VLESS 节点")
    head_n = 0
    if not args.no_prev:
        prev = load_previous_usable()
        if prev:
            nodes = merge_previous(nodes, prev)
            head_n = sum(1 for n in nodes if n.get("_prev"))
            print(f"   合并上一批 {len(prev)} 个可用节点（{head_n} 个标记为旧节点排在前面优先重测）")
    # 新候选抽样：借鉴 aggregator 的站点质量思路 —— 按来源历史命中率加权抽样（而非纯随机）
    import random as _random
    rng = _random.Random()
    tail = nodes[head_n:]
    def _rank(n):
        if n["security"] == "reality" and n["type"] in ("tcp", "raw"):
            return 0
        if n["type"] == "ws" and n["security"] in ("tls", "none", ""):
            return 1
        if n["security"] == "tls":
            return 2
        return 3
    st_map = load_source_stats()
    quota = max(0, args.limit - head_n)
    if quota and len(tail) > quota:
        picked = weighted_sample(tail, min(len(tail), quota * 3), lambda n: source_weight(st_map, n.get("_src", "")), rng)
        print(f"   按来源质量加权抽样 {len(picked)}/{len(tail)} 个候选（已统计 {len(st_map)} 个源）")
    else:
        picked = list(tail)
    picked.sort(key=_rank)  # 稳定排序：同 rank 内保持加权抽样结果
    nodes = nodes[:head_n] + picked
    if args.save_cache:
        cp = os.path.splitext(args.out)[0] + ".cache.json"
        json.dump({"nodes": nodes, "sources_ok": nok, "sources_total": nsrc}, open(cp, "w", encoding="utf-8"), ensure_ascii=False)
        print(f"   已缓存节点列表到 {cp}（下次可加 --cache {cp} 复用）")
    print(f"2) 用 sing-box 实测前 {min(args.limit, len(nodes))} 个候选（{args.workers} 并发）…")
    results = run_checks(args.singbox, nodes, args.limit, args.workers)
    print("3) 写出结果 …")
    data = write_report(nodes, results, nok, args.out)
    if args.web_out:
        usable_res = [r for r in data["nodes"] if r.get("usable")]
        if not args.no_cn_probe:
            # 国内延迟 + 国内可达性一次探测完成：用 Globalping 大陆 probe 对节点真实端口做 TCP 握手，
            # timings.tcp 即国内延迟 cn_ms（比 ICMP ping 更贴合代理实际连接，且不受 ICMP 单独被墙影响），
            # 同时可识别 TCP 不通 / TLS SNI 被 RST 的被墙节点。
            # Globalping 匿名限额 250 tests/hour，每 30 分钟一轮，每轮最多 70 个节点（+ TLS SNI 复核）。
            t_cn = time.time()
            for r in usable_res:
                r["cn_ms"] = None
                r["cn_tcp_ok"] = None
                r["cn_sni_ok"] = None
            results = _retest_strict(args.singbox, results, args.workers); usable_res = [r for r in results if r.get("usable")]; reach_cand = _select_cn(results, 40)
            reach_cand.sort(key=lambda r: (-float(r["speed_mbps"]), float(r.get("google_ms") or 9e9)))
            _div = []; _port_cnt = {}; _net_cnt = {}
            for r in reach_cand:
                if float(r["speed_mbps"]) < 0.6: continue
                _p = str(r.get("port")); _net = ".".join(str(r.get("host","")).split(".")[:3])
                if _port_cnt.get(_p, 0) >= 5 or _net_cnt.get(_net, 0) >= 2: continue
                _port_cnt[_p] = _port_cnt.get(_p, 0) + 1; _net_cnt[_net] = _net_cnt.get(_net, 0) + 1
                _div.append(r)
                if len(_div) >= 40: break
            reach_cand = _div  # diversified by port/subnet, speed>=1, Globalping token quota
            print(f"3.5) 国内 TCP/TLS 可达性 + 国内延迟实测（Globalping 大陆 probe，{len(reach_cand)}/{len(usable_res)} 个候选）…", flush=True)
            try:
                _gp_h = {"User-Agent": "mf-nodes-cn-probe"}
                _gp_t = os.environ.get("GLOBALPING_TOKEN", "").strip()
                if _gp_t:
                    _gp_h["Authorization"] = f"Bearer {_gp_t}"
                _lim = requests.get("https://api.globalping.io/v1/limits", headers=_gp_h, timeout=10).json()
                _rem = (((_lim.get("rateLimit") or {}).get("measurements") or {}).get("remaining"))
                print(f"   Globalping remaining={_rem}", flush=True)
                if isinstance(_rem, (int, float)) and _rem < len(reach_cand) * 3:
                    reach_cand = reach_cand[:max(0, int(_rem) // 3)]
                    print(f"   额度不足，候选缩减为 {len(reach_cand)}", flush=True)
            except Exception:
                pass
            reach = globalping_cn_reach_probe(reach_cand)
            blocked = 0
            reason_sample = []
            for r in reach_cand:
                v = reach.get(f'{r["host"]}:{r["port"]}') or {}
                r["cn_tcp_ok"] = v.get("tcp_ok"); r["cn_probes"] = v.get("cn_probes")
                r["cn_sni_ok"] = v.get("sni_ok")
                if v.get("tcp_ok") and isinstance(v.get("tcp_ms"), (int, float)):
                    r["cn_ms"] = v["tcp_ms"]
                if r["cn_tcp_ok"] is False or r["cn_sni_ok"] is False:
                    blocked += 1
                    why = "TCP 不通" if r["cn_tcp_ok"] is False else "SNI 域名被阻断"
                    if len(reason_sample) < 5:
                        reason_sample.append(f'{r["host"]}:{r["port"]} {why} | {v.get("_detail") or v.get("_sni_detail") or ""}')
            # 防误杀：若几乎全部被判「国内不通」，多半是 Globalping 大陆 probe 整体故障/限流，而非全网被墙
            if len(reach_cand) >= 10 and blocked >= len(reach_cand) * 0.9:
                print(f"   ⚠ 国内探测 {blocked}/{len(reach_cand)} 全部失败，疑似 Globalping 大陆 probe 故障/限流，15 秒后降并发重试 …", flush=True)
                time.sleep(15)
                reach = globalping_cn_reach_probe(reach_cand, workers=4)
                blocked = 0
                reason_sample = []
                for r in reach_cand:
                    v = reach.get(f'{r["host"]}:{r["port"]}') or {}
                    r["cn_tcp_ok"] = v.get("tcp_ok"); r["cn_probes"] = v.get("cn_probes")
                    r["cn_sni_ok"] = v.get("sni_ok")
                    r["cn_ms"] = v.get("tcp_ms") if (v.get("tcp_ok") and isinstance(v.get("tcp_ms"), (int, float))) else None
                    if r["cn_tcp_ok"] is False or r["cn_sni_ok"] is False:
                        blocked += 1
                        if len(reason_sample) < 5:
                            reason_sample.append(f'{r["host"]}:{r["port"]} | {v.get("_detail") or v.get("_sni_detail") or ""}')
                if blocked >= len(reach_cand) * 0.9:
                    print("   ⚠ 重试仍判定全失败：本轮不采用国内探测结果，保留线上上一批可用节点（见 KV 上传保护）", flush=True)
                    for r in reach_cand:
                        r["cn_ms"] = None
                        r["cn_tcp_ok"] = None
                        r["cn_sni_ok"] = None
                    blocked = 0
            if reason_sample:
                for s in reason_sample:
                    print("   detail:", s[:220], flush=True)
            ok_cn = sum(1 for r in reach_cand
                        if isinstance(r.get("cn_ms"), (int, float))
                        and r["cn_tcp_ok"] is not False and r["cn_sni_ok"] is not False)
            print(f"   国内 TCP/TLS 可达 {ok_cn}/{len(reach_cand)} 个，剔除 {blocked} 个，耗时 {time.time()-t_cn:.0f}s", flush=True)
            if ok_cn:
                data["cn_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        results = _promote_cn(args.singbox, results, args.workers)
        wp = write_web_data(data, args.web_out)
        print(f"   前端端到端数据已写入 {wp}")
        # 更新来源质量统计（供下一轮加权抽样）
        try:
            with open(wp, encoding="utf-8") as f:
                web = json.load(f)
            final_keys = {(x["host"], x["port"]) for x in web.get("nodes", []) if x.get("usable")}
            stats = load_source_stats()
            for r in data["nodes"]:
                src = r.get("_src") or ""
                if not src:
                    continue
                st = stats.setdefault(src, {"attempts": 0, "ok3": 0, "fast": 0})
                st["attempts"] = int(st.get("attempts", 0)) + 1
                if r.get("usable"):
                    st["ok3"] = int(st.get("ok3", 0)) + 1
                if (r["host"], r["port"]) in final_keys:
                    st["fast"] = int(st.get("fast", 0)) + 1
            save_source_stats(stats)
            print(f"   来源质量统计已更新（{len(stats)} 个源）")
        except Exception as e:
            print("   来源质量统计更新失败（忽略）:", type(e).__name__)
    if not args.no_report and data["usable"]:
        okp = report_to_worker(data)
        print(f"4) 已回传结果到 mf.share1223.loc.cc：{'OK' if okp else '失败'}")
    print("\n可用节点 TOP 10：")
    for r in data["usable_nodes"][:10]:
        print(f"  y={r['youtube_ms']}ms g={r['google_ms']}ms spd={r['speed_mbps']}Mbps  {r['security']}/{r['type']}  {r['name'][:34]}")


if __name__ == "__main__":
    main()
