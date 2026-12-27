
// mf-nodes — VLESS 免费节点抓取 / 实测 / 选择 / 导出（Cloudflare Workers）
// 静态页由 Workers Assets（public/index.html）提供
// 接口：
//   GET /api/scan    → 拉源、去重、并发实测（Google / YouTube / 握手延迟）→ 返回可用节点（按快慢排序）
//   GET /api/speed   → 对指定节点（?host=&port=）做一次速度测试（供前端“测速”按钮）
//   GET /api/health  → 健康检查
// 说明：Workers 运行时无法从 CF 边缘直接发起 VLESS 隧道（reality/tcp 协议客户端实现依赖本地网络栈），
// 因此这里对每个节点做「从 CF 边缘 TLS/TCP 握手实测 + 边缘直连 Google/YouTube 实测」；返回的 vless://
// 链接是完整客户端配置，由用户客户端导入使用。

import { connect } from "cloudflare:sockets";

const SOURCES = [
  "https://raw.githubusercontent.com/Au1rxx/free-vpn-subscriptions/main/output/v2ray-base64.txt",
  "https://raw.githubusercontent.com/Au1rxx/free-vpn-subscriptions/refs/heads/main/output/v2ray-base64.txt",
  "https://vlessnode.github.io/uploads/2026/12/0-20261212.txt",
  "https://vlessnode.github.io/uploads/2026/12/1-20261212.txt",
  "https://www.xrayvip.com/free.txt",
  "https://raw.githubusercontent.com/MustafaBaqer/VestraNet-Nodes/main/protocols/vless.txt",
  "https://raw.githubusercontent.com/MustafaBaqer/VestraNet-Nodes/main/protocols/vmess.txt",
  "https://raw.githubusercontent.com/MustafaBaqer/VestraNet-Nodes/main/protocols/trojan.txt",
  "https://raw.githubusercontent.com/chenzhihan1751-cyber/node-sub-zixf/main/sub/v2ray.txt",
  "https://raw.githubusercontent.com/chenzhihan1751-cyber/node-sub-zixf/main/sub/base64.txt",
  "https://raw.githubusercontent.com/Leechuihui/FreeHarbor/main/sub/all.txt",
  "https://raw.githubusercontent.com/Leechuihui/FreeHarbor/main/sub/vless.txt",
  "https://raw.githubusercontent.com/Leechuihui/FreeHarbor/main/sub/vmess.txt",
  "https://raw.githubusercontent.com/Leechuihui/FreeHarbor/main/sub/best.txt",
  "https://raw.githubusercontent.com/chengaopan/AutoMergePublicNodes/master/list.txt",
  "https://raw.githubusercontent.com/chengaopan/AutoMergePublicNodes/master/list_raw.txt",
  "https://raw.githubusercontent.com/zhuhaiuk/free-nodes/main/nodes.txt",
  "https://raw.githubusercontent.com/Pawdroid/Free-servers/main/sub"
];

const CONFIG = {
  MAX_NODES: 60,        // 每次实测前 60 个候选（快于 CF 子请求限制；sockets 连接不占配额）
  CONCURRENCY: 12,
  TCP_TIMEOUT_MS: 3000,
  VERIFY_TIMEOUT_MS: 5000,
  SPEED_TIMEOUT_MS: 6000
};

const CORS = {
  "access-control-allow-origin": "*",
  "access-control-allow-methods": "GET,POST,OPTIONS",
  "access-control-allow-headers": "content-type"
};
const UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

function json(obj, status = 200) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { "content-type": "application/json; charset=utf-8", "cache-control": "no-store", ...CORS }
  });
}

function decodeMaybeBase64(text) {
  let t = text.trim();
  if (!t) return "";
  if (t.includes("://")) return t;
  try {
    const bin = atob(t.replace(/\s+/g, ""));
    const bytes = Uint8Array.from(bin, c => c.charCodeAt(0));
    return new TextDecoder().decode(bytes);
  } catch (_) {
    return t;
  }
}

function parseVless(uri) {
  uri = uri.trim();
  if (!uri.startsWith("vless://")) return null;
  const m = uri.match(/^vless:\/\/([^@]+)@([^:/?#]+):(\d+)(.*)$/);
  if (!m) return null;
  const uid = m[1], host = m[2], port = parseInt(m[3], 10);
  if (!(port > 0 && port < 65536)) return null;
  let rest = m[4] || "", frag = "";
  const hi = rest.indexOf("#");
  if (hi >= 0) { frag = rest.slice(hi + 1); rest = rest.slice(0, hi); }
  // rest 开头可能是 ? 或 &（部分 URI 没有问号），统一去掉
  rest = rest.replace(/^[?&]+/, "");
  const q = {};
  rest.replace(/^\?/, "").split("&").forEach(kv => {
    const i = kv.indexOf("=");
    if (i > 0) { try { q[decodeURIComponent(kv.slice(0, i))] = decodeURIComponent(kv.slice(i + 1)); } catch (_) {} }
  });
  return {
    uri, uid, host, port,
    name: frag || host,
    security: q.security || "",
    type: q.type || "tcp",
    sni: q.sni || q.host || "",
    flow: q.flow || "",
    path: q.path ? (q.path.startsWith("/") ? q.path : "/" + q.path) : "/",
    hostParam: q.host || ""
  };
}

async function fetchWithTimeout(url, opts = {}, ms = 9000) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), ms);
  try {
    return await fetch(url, { ...opts, signal: ctrl.signal, cf: { cacheTtl: 0, cacheEverything: false } });
  } finally {
    clearTimeout(timer);
  }
}

/** 握手探测：从 CF 边缘对节点 host:port 发起 https HEAD，TLS 握手成功即视为可达 */
async function probeNode(node, timeoutMs) {
  const t0 = Date.now();
  try {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    let status = 0;
    try {
      // 优先 http（TLS 端口上会握手失败），失败再试 https；用 GET 而非 HEAD 以增加成功率
      let res;
      try {
        res = await fetch(`http://${node.host}:${node.port}/`, { method: "GET", signal: ctrl.signal, redirect: "manual", cf: { cacheTtl: 0 }, headers: { "user-agent": UA } });
      } catch (_) {
        res = await fetch(`https://${node.host}:${node.port}/`, { method: "GET", signal: ctrl.signal, redirect: "manual", cf: { cacheTtl: 0 }, headers: { "user-agent": UA } });
      }
      status = res.status;
      try { res.body && res.body.cancel(); } catch (_) {}
    } catch (_) {
      status = 0;
    }
    clearTimeout(timer);
    return { ok: status > 0, ms: Date.now() - t0, status };
  } catch (_) {
    return { ok: false, ms: null, status: 0 };
  }
}

/** 从 CF 边缘直连目标，测延迟 */
async function probeTarget(url, timeoutMs) {
  const t0 = Date.now();
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetch(url, { signal: ctrl.signal, redirect: "follow", cf: { cacheTtl: 0 }, headers: { "user-agent": UA } });
    const ok = res.status >= 200 && res.status < 400;
    return { ok, ms: Date.now() - t0, status: res.status };
  } catch (_) {
    return { ok: false, ms: null, status: 0 };
  } finally {
    clearTimeout(timer);
  }
}

/** 从 CF 边缘下载小文件测速（Mbps） */
async function probeSpeed(url, timeoutMs) {
  try {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    const t0 = Date.now();
    const res = await fetch(url, { signal: ctrl.signal, cf: { cacheTtl: 0 }, headers: { "user-agent": UA } });
    const buf = await res.arrayBuffer();
    clearTimeout(timer);
    const dt = (Date.now() - t0) / 1000;
    return dt > 0 ? Math.round((buf.byteLength * 8 / dt / 1e6) * 100) / 100 : null;
  } catch (_) {
    return null;
  }
}

/** 真实 TCP 连通性探测（cloudflare:sockets）：连接 + 等 opened 事件确认真正握手成功 */
async function tcpConnect(host, port, timeoutMs) {
  const t0 = Date.now();
  let socket = null;
  try {
    socket = connect({ hostname: host, port });
    const timeoutPromise = new Promise((_, rej) => setTimeout(() => rej(new Error("timeout")), timeoutMs));
    const opened = Promise.resolve(socket.opened);
    await Promise.race([opened, timeoutPromise]);
    const ms = Date.now() - t0;
    try { socket.close(); } catch (_) {}
    return { ok: true, ms };
  } catch (e) {
    if (socket) { try { socket.close(); } catch (_) {} }
    return { ok: false, ms: null, err: String(e && e.message || e).slice(0, 200) };
  }
}

function uuidBytes(uuid) {
  const hex = uuid.replace(/-/g, "");
  const out = new Uint8Array(16);
  for (let i = 0; i < 16; i++) out[i] = parseInt(hex.substr(i * 2, 2), 16);
  return out;
}

/** 构造 VLESS 请求头：[ver(1)][uuid(16)][addons_len(1)][cmd(1)][port(2)][atype(1)][addr(n)] */
function encodeVlessRequest(uuid, targetHost, targetPort) {
  const id = uuidBytes(uuid);
  const hb = new TextEncoder().encode(targetHost);
  const out = new Uint8Array(1 + 16 + 1 + 1 + 2 + 1 + hb.length);
  let p = 0;
  out[p++] = 0;
  out.set(id, p); p += 16;
  out[p++] = 0;
  out[p++] = 1;
  out[p++] = (targetPort >> 8) & 255;
  out[p++] = targetPort & 255;
  out[p++] = 2;
  out.set(hb, p); p += hb.length;
  return out.slice(0, p);
}

/** 通过 VLESS-over-WS 节点真实访问目标 URL：读到 HTTP 响应头即算成功 */
async function wsVerify(node, targetHost, targetPort, path, timeoutMs) {
  const t0 = Date.now();
  const proto = node.security === "tls" ? "wss://" : "ws://";
  let ws;
  try {
    ws = new WebSocket(`${proto}${node.host}:${node.port}${node.path || "/"}`);
  } catch (e) {
    return { ok: false, ms: null, status: 0, err: "ctor:" + String(e && e.message || e).slice(0, 40) };
  }
  ws.binaryType = "arraybuffer";
  return await new Promise((resolve) => {
    let buffer = new Uint8Array(0);
    let done = false;
    const finish = (ok, extra) => { if (done) return; done = true; clearTimeout(timer); try { ws.close(); } catch (_) {} resolve({ ok, ms: Date.now() - t0, ...extra }); };
    const timer = setTimeout(() => finish(false, { status: 0 }), timeoutMs);
    ws.onopen = () => {
      try {
        const hdr = encodeVlessRequest(node.uid, targetHost, targetPort);
        const reqText = `GET ${path || "/"} HTTP/1.1\r\nHost: ${targetHost}\r\nUser-Agent: Mozilla/5.0\r\nAccept: */*\r\nConnection: close\r\n\r\n`;
        // 先发 VLESS 头，再发 HTTP 请求（分两条消息）
        ws.send(hdr.buffer);
        ws.send(new TextEncoder().encode(reqText));
      } catch (_) { finish(false, { status: 0 }); }
    };
    ws.onmessage = (ev) => {
      const chunk = new Uint8Array(ev.data);
      const merged = new Uint8Array(buffer.length + chunk.length);
      merged.set(buffer, 0); merged.set(chunk, buffer.length);
      buffer = merged;
      // VLESS 响应开头可能带 [version(1)][addons_len(1)][addons] 前缀，这里尝试 0/2/3 字节偏移
      for (const off of [0, 2, 3]) {
        if (buffer.length <= off + 8) continue;
        const head = new TextDecoder().decode(buffer.slice(off, Math.min(buffer.length, off + 64))).toLowerCase();
        if (head.startsWith("http/")) {
          const code = parseInt(head.split(" ")[1] || "0", 10);
          finish(code >= 200 && code < 400, { status: code });
          return;
        }
      }
      if (buffer.length > 600) finish(false, { status: 0 }); // 读太多了还没匹配，判失败
    };
    ws.onerror = () => finish(false, { status: 0, err: "ws-error" });
    ws.onclose = () => finish(false, { status: 0, err: "ws-close" });
  });
}

let cache = { ts: 0, data: null };
let e2eCache = null; // 最近一次 sing-box 端到端验证结果（外部脚本上报）

async function scan() {
  if (cache.data && (Date.now() - cache.ts) < 4 * 60 * 1000) return cache.data;

  // === 关键：先做边缘直连（此时还没花任何子请求配额）===
  async function probeOut(url) {
    const t0 = Date.now();
    try {
      const r = await fetch(url);
      let ok = r.status >= 200 && r.status < 400;
      // 读一点 body 以确保子请求完成计数，防止悬挂子请求占用配额
      try { await r.arrayBuffer(); } catch (_) {}
      return { ok, status: r.status, ms: Date.now() - t0 };
    } catch (e) {
      return { ok: false, status: 0, ms: null, err: String(e && e.message || e).slice(0, 80) };
    }
  }
  const edge = { google_ok: false, google_ms: null, youtube_ok: false, youtube_ms: null, speed_mbps: null };
  const eg = await probeOut("https://www.google.com/generate_204");
  if (eg.ok) { edge.google_ok = true; edge.google_ms = eg.ms; }
  const ey = await probeOut("https://www.youtube.com/robots.txt");
  if (ey.ok) { edge.youtube_ok = true; edge.youtube_ms = ey.ms; }
  if (edge.google_ok || edge.youtube_ok) {
    try {
      const t1 = Date.now();
      const r2 = await fetch("https://i.ytimg.com/vi/7wtfhZwyrcc/hqdefault.jpg");
      const buf = await r2.arrayBuffer();
      const dt = (Date.now() - t1) / 1000;
      if (dt > 0) edge.speed_mbps = Math.round((buf.byteLength * 8 / dt / 1e6) * 100) / 100;
    } catch (_) {}
  }

  // === 再拉源（5 个子请求）===
  const texts = await Promise.all(SOURCES.map(async u => {
    try {
      const r = await fetchWithTimeout(u, { headers: { "user-agent": UA } }, 9000);
      if (!r.ok) return "";
      return await r.text();
    } catch (_) { return ""; }
  }));

  const byKey = new Map();
  let sourceOk = 0;
  for (const raw of texts) {
    if (!raw) continue;
    sourceOk++;
    const text = decodeMaybeBase64(raw);
    for (const line of text.split(/[\r\n]+/)) {
      const n = parseVless(line);
      if (n) { const k = n.uid + "|" + n.host + "|" + n.port; if (!byKey.has(k)) byKey.set(k, n); }
    }
  }
  const all = Array.from(byKey.values());
  if (!all.length) return { ok: false, error: "NO_SOURCES", message: "源站暂时拉不到节点，请稍后重试" };

  // 排序：ws+tls 优先（端到端可验证的节点最有用），其次 reality/tcp，再其余
  const rank = n => {
    let s = 0;
    // 实测: reality/tcp 最稳（server IP 直连），ws 多为失效 CDN 节点，排后
    if (n.security === "reality" && (n.type === "tcp" || n.type === "raw")) s += 0;
    else if (n.type === "ws" && (n.security === "tls" || n.security === "none")) s += 1;
    else if (n.security === "tls") s += 2;
    else s += 3;
    return s;
  };
  all.sort((a2, b2) => (rank(a2) - rank(b2)) || ((a2.port === 52014 ? 0 : 1) - (b2.port === 52014 ? 0 : 1)) || (a2.host < b2.host ? -1 : 1));

  // 分层抽样：WS 节点 12 个 + Reality/TCP 540 个中抽 24 个 + 其它 24 个（保证结果多样性）
  const tierA = [], tierB = [], tierC = [];
  const seen2 = new Set();
  for (const n of all) {
    const k = n.host + ":" + n.port;
    if (seen2.has(k)) continue;
    seen2.add(k);
    if (n.type === "ws" && (n.security === "tls" || n.security === "none")) tierA.push(n);
    else if (n.security === "reality" && (n.type === "tcp" || n.type === "raw")) tierB.push(n);
    else tierC.push(n);
  }
  const cand = [...tierB.slice(0, 44), ...tierA.slice(0, 8), ...tierC.slice(0, 8)];
  const candidates = cand.slice(0, 60);

  // === 并发 TCP 连接探测（cloudflare:sockets，不占子请求配额；ONLY 小并发减少超时）===
  const results = new Array(candidates.length);
  let cursor = 0;
  async function worker2() {
    while (cursor < candidates.length) {
      const i = cursor++;
      const n = candidates[i];
      const c = await tcpConnect(n.host, n.port, CONFIG.TCP_TIMEOUT_MS);
      results[i] = {
        key: n.uid + "|" + n.host + ":" + n.port,
        uid: n.uid, uri: n.uri, host: n.host, port: n.port, name: n.name,
        security: n.security, type: n.type, sni: n.sni, flow: n.flow,
        reachable: c.ok === true,
        tcp_ms: c.ms,
        usable: c.ok === true,
        conn_err: c.err || ""
      };
    }
  }
  await Promise.all(Array.from({ length: CONFIG.CONCURRENCY }, worker2));
  results.sort((x, y) => (Number(y.usable) - Number(x.usable)) || ((x.tcp_ms == null ? 9e9 : x.tcp_ms) - (y.tcp_ms == null ? 9e9 : y.tcp_ms)));

  // 4.5) 把外部 sing-box 端到端验证结果（由本仓库 scripts/singbox_check.py 产出、经 /api/singbox 上报）合并进来
  let e2e = null;
  try { e2e = e2eCache || null; } catch (_) {}
  const e2eMap = new Map((((e2e && e2e.nodes) || [])).map(x => [x.host + ":" + x.port, x]));
  for (const r of results) {
    const m = e2eMap.get(r.host + ":" + r.port) || e2eMap.get(r.host + "|" + r.port);
    if (m) {
      r.e2e = true;
      r.ok_google = !!m.ok_google;
      r.ok_youtube = !!m.ok_youtube;
      r.google_ms = m.google_ms;
      r.youtube_ms = m.youtube_ms;
      r.speed_mbps = m.speed_mbps;
      r.exit_ip = m.exit_ip || null;
      r.usable = !!(m.ok_google && m.ok_youtube);
    }
  }
  results.sort((a, b) => {
    const ae = a.e2e ? 0 : 1, be = b.e2e ? 0 : 1;
    if (ae !== be) return ae - be;                       // 有端到端验证的排最前
    if (a.usable !== b.usable) return a.usable ? -1 : 1;
    const ay = a.youtube_ms == null ? 9e9 : a.youtube_ms, by = b.youtube_ms == null ? 9e9 : b.youtube_ms;
    if (ay !== by) return ay - by;                        // 端到端快的在前
    return (a.tcp_ms == null ? 9e9 : a.tcp_ms) - (b.tcp_ms == null ? 9e9 : b.tcp_ms);
  });
  const usableCount = results.filter(r => r.usable).length;
  const data = {
    ok: true,
    sources_ok: sourceOk,
    total_fetched: all.length,
    tested: results.length,
    reachable: results.filter(r => r.reachable).length,
    usable: usableCount,
    generated_at: new Date().toISOString(),
    edge,
    e2e_loaded: e2eCache ? { generated_at: e2eCache.generated_at, usable: e2eCache.usable, tested: e2eCache.tested, matched: results.filter(r => r.e2e).length } : null,
    nodes: results
  };
  cache = { ts: Date.now(), data };
  return data;
}

async function dispatchRefresh(env) {
  // 用 GitHub API 触发 refresh-e2e workflow（workflow_dispatch）
  // 原因：GitHub Actions 的 schedule 事件目前不触发（平台问题），改由 Cloudflare Cron 驱动
  const pat = env.GITHUB_PAT;
  if (!pat) return { ok: false, error: "no GITHUB_PAT" };
  const res = await fetch(
    "https://api.github.com/repos/share1223/mf-nodes/actions/workflows/refresh-e2e.yml/dispatches",
    {
      method: "POST",
      headers: {
        "Authorization": "Bearer " + pat,
        "Accept": "application/vnd.github+json",
        "User-Agent": "mf-nodes-cron",
        "Content-Type": "application/json"
      },
      body: JSON.stringify({ ref: "main" })
    }
  );
  return { ok: res.ok, status: res.status };
}

// ---------------------------------------------------------------------------
// /api/nodes —— 前端唯一数据入口（核心逻辑在服务端）
// e2e 数据不再作为静态文件公开（data/e2e.json 随 Worker 打包，/e2e.json 已下线 410）；
// 服务端完成：KV 国内延迟回退合并 → 过滤（三平台全通 + 有国内延迟 + 有速度）→ 按国内延迟升序重新编号 share1223-N。
// ---------------------------------------------------------------------------
const CN_KV_KEY = "cn:latest";
const NODE_DATA_URLS = [
  "https://raw.githubusercontent.com/share1223/mf-nodes/main/data/e2e.json",
  "https://cdn.jsdelivr.net/gh/share1223/mf-nodes@main/data/e2e.json"
];
let nodeDataCache = { ts: 0, data: null };

// 数据源优先 GitHub raw（workflow 每轮 commit 回仓库），彻底绕开 Cloudflare KV 免费写配额 429；
// KV（e2e:data）仅作回退。边缘缓存 2 分钟防止每请求回源。
async function loadNodeData(env) {
  const now = Date.now();
  if (nodeDataCache.data && now - nodeDataCache.ts < 2 * 60 * 1000) return nodeDataCache.data;
  for (const u of NODE_DATA_URLS) {
    try {
      const r = await fetch(u, {
        cf: { cacheTtl: 60 },
        headers: { "User-Agent": "mf-nodes", "Cache-Control": "no-cache" }
      });
      if (r.ok) {
        const d = await r.json();
        if (d && Array.isArray(d.nodes)) {
          nodeDataCache = { ts: now, data: d };
          return d;
        }
      }
    } catch (e) {}
  }
  try {
    if (env.CN_KV) return await env.CN_KV.get("e2e:data", { type: "json", cacheTtl: 0 });
  } catch (e) {}
  return null;
}

// 本机国内网络实测反馈黑名单（仓库 data/blocklist.json，改 JSON 即生效，无需重新部署 Worker）
const BLOCKLIST_URLS = [
  "https://raw.githubusercontent.com/share1223/mf-nodes/main/data/blocklist.json",
  "https://cdn.jsdelivr.net/gh/share1223/mf-nodes@main/data/blocklist.json"
];
let blocklistCache = { ts: 0, at: null, data: { hosts: new Set(), domains: new Set() } };

async function loadBlocklist() {
  const now = Date.now();
  if (blocklistCache.data && now - blocklistCache.ts < 60 * 1000) return blocklistCache.data;
  const bust = "?v=" + Math.floor(now / 60000); // 破 CDN 缓存，改 JSON 后 1 分钟内生效
  for (const base of BLOCKLIST_URLS) {
    try {
      const r = await fetch(base + bust, {
        cf: { cacheTtl: 0, cacheEverything: false },
        headers: { "User-Agent": "mf-nodes", "Cache-Control": "no-cache" }
      });
      if (!r.ok) continue;
      const d = await r.json();
      if (d && Array.isArray(d.hosts)) {
        blocklistCache = {
          ts: now,
          at: d.updated_at || null,
          data: {
            hosts: new Set(d.hosts.map(s => String(s || "").toLowerCase()).filter(Boolean)),
            domains: new Set((Array.isArray(d.domains) ? d.domains : []).map(s => String(s || "").toLowerCase()).filter(Boolean))
          }
        };
        return blocklistCache.data;
      }
    } catch (e) {}
  }
  return blocklistCache.data; // 回退沿用上次缓存（初始为空）
}

// 同源分组：域名取 eTLD+1（最后两段），IPv4 取 /24，用于同源最多 2 个
function groupOf(host) {
  const h = String(host || "").toLowerCase().replace(/^\[|\]$/g, "");
  if (/^\d+(\.\d+){3}$/.test(h)) return h.split(".").slice(0, 3).join(".");
  const p = h.split(".").filter(Boolean);
  return p.length >= 2 ? p.slice(-2).join(".") : h;
}

function isBlockedNode(n, bl) {
  const host = String(n.host || "").toLowerCase();
  if (!host) return true;
  if (bl.hosts.has(host + ":" + n.port) || bl.hosts.has(host)) return true;
  const g = groupOf(host);
  return bl.domains.has(g) || bl.domains.has(host);
}

function isNum(v) { return typeof v === "number" && isFinite(v); }

// 高速优先软加权（已按速度降序排好）：≥0.5 Mb/s 优先占同源名额；高速足够（≥3）时
// 低速节点不硬砍，但同源限 1 个且最多补 6 个。返回 { nodes, fastCount }。
function applyFastSoftCap(nodes) {
  const FAST_MIN = 0.5;
  const isFast = (n) => isNum(n.speed_mbps) && n.speed_mbps >= FAST_MIN;
  const fastCount = nodes.filter(isFast).length;
  const richFast = fastCount >= 3;
  const slowQuota = richFast ? 6 : nodes.length;
  const groupCount = new Map();
  let slowKept = 0;
  const out = nodes.filter(n => {
    const fast = isFast(n);
    if (!fast && slowKept >= slowQuota) return false;
    const g = groupOf(n.host);
    const cap = fast ? 2 : (richFast ? 1 : 2);
    const c = groupCount.get(g) || 0;
    if (c >= cap) return false;
    groupCount.set(g, c + 1);
    if (!fast) slowKept++;
    return true;
  });
  return { nodes: out, fastCount };
}

async function handleNodes(request, env) {
  let data = await loadNodeData(env);
  if (!data || !Array.isArray(data.nodes)) {
    return json({ ok: false, error: "no data yet" }, 503);
  }
  const rawNodes = data.nodes;
  const ageMs = Date.now() - Date.parse(data.generated_at||"");
  const stale = !(ageMs>=0 && ageMs <= 75*60*1000); // stale batch must not masquerade as usable (X dead)
  // 老数据没有 cn_at 时，用 KV 里的国内探测回退合并
  if (!data.cn_at) {
    let cn = null;
    try {
      if (env.CN_KV) {
        const raw = await env.CN_KV.get(CN_KV_KEY);
        if (raw) cn = JSON.parse(raw);
      }
    } catch (e) { cn = null; }
    if (cn && cn.items) {
      for (const n of rawNodes) {
        const ms = cn.items[n.host + ":" + n.port];
        n.cn_ms = isNum(ms) ? ms : null;
      }
      data.cn_at = cn.at || null;
    }
  }
  // 服务端最终口径：三平台全通 + 有国内延迟 + 有速度 + 国内 TCP/TLS 实测可达 才展示
  const cnBlocked = (n) => { if (!n) return true; const sec = String(n.security || "").toLowerCase(); const sni = String(n.sni || n.server_name || n.host || "").toLowerCase(); return n.cn_tcp_ok !== true || !(Number(n.cn_probes) >= 2) || n.cn_sni_ok === false || !(sec === "tls" || sec === "reality") || sni.includes("pages.dev") || sni.includes("workers.dev") || sni.includes("trycloudflare"); };
  const bl = await loadBlocklist();
  let usable = stale ? [] : rawNodes.filter(n => n && n.usable && n.ok_google && n.ok_youtube && n.ok_twitter && !cnBlocked(n) && !isBlockedNode(n, bl)); usable = [...new Map(usable.sort((a,b)=>((isNum(a.speed_mbps)?a.speed_mbps:-1e15)-(isNum(b.speed_mbps)?b.speed_mbps:-1e15))||((isNum(b.cn_ms)?b.cn_ms:1e15)-(isNum(a.cn_ms)?a.cn_ms:1e15))).map(n=>[(n.exit_ip||n.host+":"+n.port),n])).values()]; usable = [...new Map(usable.map(n=>[n.host+":"+n.port,n])).values()];
  // 排序：速度降序优先、国内延迟升序次之（编号 share1223-N 按此顺序；前端默认按国内延迟升序展示）
  usable.sort((a, b) => ((isNum(b.speed_mbps) ? b.speed_mbps : -1e15) - (isNum(a.speed_mbps) ? a.speed_mbps : -1e15))
    || ((isNum(a.cn_ms) ? a.cn_ms : 1e15) - (isNum(b.cn_ms) ? b.cn_ms : 1e15))
    || String(a.host || "").localeCompare(String(b.host || "")));
  const capped = applyFastSoftCap(usable);
  usable = capped.nodes;
  // 按筛选后顺序重新编号（同步改 uri 备注）
  const out = usable.map((n, i) => {
    const label = "share1223-" + (i + 1);
    let uri = String(n.uri || "");
    const hi = uri.indexOf("#");
    uri = hi >= 0 ? uri.slice(0, hi) + "#" + label : uri + "#" + label;
    return {
      name: label, host: n.host, port: n.port, security: n.security || "", type: n.type || "",
      uri, cn_ms: n.cn_ms, cn_probes: n.cn_probes ?? null, google_ms: n.google_ms ?? null, youtube_ms: n.youtube_ms ?? null, twitter_ms: n.twitter_ms ?? null, speed_mbps: n.speed_mbps, exit_ip: n.exit_ip || null,
      is_new: !!n.is_new, usable: true
    };
  });
  return json({
    ok: true,
    generated_at: data.generated_at || null,
    cn_at: data.cn_at || null,
    tested: data.tested || 0,
    usable: out.length, stale, age_min: Number.isFinite(ageMs)?Math.round(ageMs/60000):null,
    blocklist_count: bl.hosts.size + bl.domains.size,
    blocklist_at: blocklistCache.at,
    fast_count: capped.fastCount,
    nodes: out
  });
}

// ---------------------------------------------------------------------------
// 登录鉴权（口令 → HMAC 签名会话 Cookie，30 天有效；防匿名抓 /api/nodes）
//   Worker secrets：SITE_PASSWORD（访问口令）、AUTH_SECRET（HMAC 密钥）
//   POST /api/login  {password} → Set-Cookie: mf_session=<payload>.<sig>; HttpOnly; Secure; SameSite=Lax
//   POST /api/logout → 清 Cookie
//   GET  /api/me     → { authed: bool }
//   除 /api/login、/api/logout、/api/me、/api/health、/api/dispatch、/api/cn-probe 外，
//   所有 /api/* 未登录一律 401（x-cron-key == GITHUB_PAT 也放行，供云端脚本用）。
// ---------------------------------------------------------------------------
const COOKIE_NAME = "mf_session";
const SESSION_TTL = 30 * 24 * 3600; // 30 天（秒）

function b64url(buf) {
  const bytes = new Uint8Array(buf);
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

async function hmacKey(secret) {
  return crypto.subtle.importKey("raw", new TextEncoder().encode(secret),
    { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
}

async function hmacHex(secret, msg) {
  const key = await hmacKey(secret);
  const sig = await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(msg));
  return b64url(sig);
}

async function signSession(env) {
  const exp = Math.floor(Date.now() / 1000) + SESSION_TTL;
  const payload = "v1." + exp;
  const sig = await hmacHex(env.AUTH_SECRET || "mf-auth-fallback", payload);
  return payload + "." + sig;
}

function getCookie(request, name) {
  const c = request.headers.get("Cookie") || "";
  const m = c.match(new RegExp("(?:^|;\\s*)" + name + "=([^;]+)"));
  return m ? m[1] : "";
}

async function verifySession(request, env) {
  let token = getCookie(request, COOKIE_NAME);
  if (!token) {
    const ah = request.headers.get("Authorization") || "";
    if (ah.startsWith("Bearer ")) token = ah.slice(7);
  }
  if (!token) return false;
  const parts = token.split(".");
  if (parts.length !== 3 || parts[0] !== "v1") return false;
  const exp = parseInt(parts[1], 10);
  if (!exp || exp < Math.floor(Date.now() / 1000)) return false;
  try {
    const sig = await hmacHex(env.AUTH_SECRET || "mf-auth-fallback", parts[0] + "." + parts[1]);
    return sig === parts[2];
  } catch (e) { return false; }
}

function safeEqual(a, b) {
  const ea = new TextEncoder().encode(String(a));
  const eb = new TextEncoder().encode(String(b));
  if (ea.length !== eb.length) return false;
  let d = 0;
  for (let i = 0; i < ea.length; i++) d |= ea[i] ^ eb[i];
  return d === 0;
}

async function handleLogin(request, env) {
  if (!env.SITE_PASSWORD) return json({ ok: false, error: "未配置访问口令（SITE_PASSWORD）" }, 500);
  const body = await request.json().catch(() => null);
  const pw = body && typeof body.password === "string" ? body.password : "";
  // 防爆破：同 IP 1 小时内失败 ≥10 次则短暂拒绝
  const ip = request.headers.get("cf-connecting-ip") || "unknown";
  const fk = "auth:fail:" + ip;
  let fails = 0;
  try { if (env.CN_KV) { const raw = await env.CN_KV.get(fk); fails = raw ? parseInt(raw, 10) || 0 : 0; } } catch (e) {}
  if (fails >= 10) return json({ ok: false, error: "尝试过于频繁，请 1 小时后再试" }, 429);
  if (!safeEqual(pw, env.SITE_PASSWORD)) {
    try { if (env.CN_KV) await env.CN_KV.put(fk, String(fails + 1), { expirationTtl: 3600 }); } catch (e) {}
    return json({ ok: false, error: "口令错误" }, 401);
  }
  try { if (env.CN_KV && fails) await env.CN_KV.delete(fk); } catch (e) {}
  const token = await signSession(env);
  const resp = json({ ok: true, exp: Math.floor(Date.now() / 1000) + SESSION_TTL });
  const h = new Headers(resp.headers);
  h.append("Set-Cookie", `${COOKIE_NAME}=${token}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=${SESSION_TTL}`);
  return new Response(resp.body, { status: 200, headers: h });
}

function handleLogout() {
  const h = new Headers({
    "content-type": "application/json; charset=utf-8",
    "cache-control": "no-store",
    "Set-Cookie": `${COOKIE_NAME}=; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=0`
  });
  return new Response(JSON.stringify({ ok: true }), { status: 200, headers: h });
}

export default {
  async scheduled(event, env, ctx) {
    // 每 30 分钟由 Cloudflare Cron Trigger 调用
    ctx.waitUntil(dispatchRefresh(env).catch(() => {}));
  },
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (request.method === "OPTIONS") return new Response(null, { status: 204, headers: CORS });
    try {
      // 访问口令已停用（用户要求 2026-12-19）：/api/* 公开；/api/dispatch 与 /api/cn-probe 仍各自校验 x-cron-key
      if (url.pathname === "/api/scan") return json(await scan());
      if (url.pathname === "/api/singbox" && request.method === "POST") {
        
        try {
          const body = await request.json();
          if (body && Array.isArray(body.nodes)) {
            e2eCache = { generated_at: body.generated_at || new Date().toISOString(), usable: body.usable || 0,
                         tested: body.tested || body.nodes.length, nodes: body.nodes };
            // 让后续 /api/scan 立即重新合并（清 scan 缓存）
            cache = { ts: 0, data: null };
            return json({ ok: true, stored: body.nodes.length });
          }
          return json({ ok: false, error: "bad body" }, 400);
        } catch (e) { return json({ ok: false, error: String(e).slice(0, 120) }, 400); }
      }
      if (url.pathname === "/api/singbox") {
        
        return json({ ok: true, e2e: e2eCache ? { generated_at: e2eCache.generated_at, usable: e2eCache.usable, tested: e2eCache.tested, count: e2eCache.nodes.length } : null });
      }
      if (url.pathname === "/api/dispatch" && request.method === "POST") {
        const key = request.headers.get("x-cron-key") || "";
if(!env.GITHUB_PAT||key!==env.GITHUB_PAT)return/**/json({ok:false,error:'forbidden'},403);        
        if (!env.GITHUB_PAT || key !== env.GITHUB_PAT) return json({ ok: false, error: "forbidden" }, 403);
        return json(await dispatchRefresh(env));
      }
      
      if (url.pathname === "/api/nodes") return handleNodes(request, env);
      if (url.pathname === "/e2e.json") return json({ ok: false, error: "e2e.json is no longer public; use /api/nodes" }, 410);
      if (url.pathname === "/api/cn-probe" && request.method === "POST") {
        const key = request.headers.get("x-cron-key") || "";
        if (!env.GITHUB_PAT || key !== env.GITHUB_PAT) return json({ ok: false, error: "forbidden" }, 403);
        const body = await request.json().catch(() => null);
        if (!body || !Array.isArray(body.items)) return json({ ok: false, error: "bad body" }, 400);
        const items = {};
        for (const it of body.items) {
          if (it && it.host && it.port && typeof it.cn_ms === "number" && isFinite(it.cn_ms)) {
            items[it.host + ":" + it.port] = Math.round(it.cn_ms);
          }
        }
        const payload = { at: new Date().toISOString(), count: Object.keys(items).length, items };
        if (env.CN_KV) await env.CN_KV.put(CN_KV_KEY, JSON.stringify(payload), { expirationTtl: 21600 });
        return json({ ok: true, stored: payload.count, at: payload.at });
      }
      if (url.pathname === "/api/cn-probe") {
        let cn = null;
        try { if (env.CN_KV) cn = await env.CN_KV.get(CN_KV_KEY, { type: "json" }); } catch (e) {}
        return json({ ok: true, cn: cn || null });
      }
      if (url.pathname === "/api/health") return json({ ok: true, name: "mf-nodes", time: new Date().toISOString() });
      if (url.pathname === "/api/speed") {
        const host = url.searchParams.get("host"), port = url.searchParams.get("port");
        if (!host || !port) return json({ ok: false, error: "bad params" }, 400);
        const c = await tcpConnect(host, parseInt(port, 10), CONFIG.TCP_TIMEOUT_MS);
        return json({ ok: c.ok, ms: c.ms, err: c.err || "" });
      }
      return json({ ok: true, name: "mf-nodes", endpoints: ["/api/scan", "/api/health", "/api/speed"] }, 200);
    } catch (e) {
      return json({ ok: false, error: "INTERNAL", message: String(e).slice(0, 200) }, 500);
    }
  }
};
