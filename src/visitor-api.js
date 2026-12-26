// visitor-api.js — GET /api/whoami（访客 IP/地区，不存日志）+ /api/feedback（推特可用反馈，KV 计数+限频）
const JSON_HEADERS = { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' };
function json(data, status) {
  return new Response(JSON.stringify(data), { status: status || 200, headers: JSON_HEADERS });
}
async function hashText(s) {
  const buf = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(s));
  return Array.from(new Uint8Array(buf)).map((b) => b.toString(16).padStart(2, '0')).join('').slice(0, 32);
}
export async function handleVisitor(request, env, pathname) {
  if (pathname === '/api/whoami') {
    if (request.method !== 'GET') return json({ error: 'method not allowed' }, 405);
    const cf = request.cf || {};
    // 只回给访客本人，不写 KV、不打日志
    return json({
      ip: request.headers.get('CF-Connecting-IP') || '',
      country: cf.country || '',
      region: cf.region || '',
      city: cf.city || '',
      asn: cf.asn || '',
      asOrganization: cf.asOrganization || '',
      colo: cf.colo || '',
      timezone: cf.timezone || '',
    });
  }
  if (pathname === '/api/feedback') {
    const kv = env.CN_KV;
    if (!kv) return json({ error: 'KV 未绑定', counts: {} }, 500);
    let counts = {};
    try { counts = JSON.parse((await kv.get('feedback:counts')) || '{}'); } catch (e) { counts = {}; }
    if (request.method === 'GET') return json({ counts });
    if (request.method !== 'POST') return json({ error: 'method not allowed' }, 405);
    let body;
    try { body = await request.json(); } catch (e) { return json({ error: '请求格式错误' }, 400); }
    const node = String((body && body.node) || '');
    if (!/^[A-Za-z0-9._-]+:\d{1,5}$/.test(node) || typeof body.ok !== 'boolean') {
      return json({ error: '参数错误' }, 400);
    }
    // 防刷：同一 IP（只存哈希）对同一节点 24 小时内只能反馈一次
    const ip = request.headers.get('CF-Connecting-IP') || 'unknown';
    const rateKey = 'fb:' + (await hashText(ip)) + ':' + node;
    if (await kv.get(rateKey)) {
      return json({ error: '你已反馈过该节点，24 小时内限一次', counts: counts[node] || { yes: 0, no: 0 } }, 429);
    }
    const cur = counts[node] || { yes: 0, no: 0 };
    if (body.ok) cur.yes += 1; else cur.no += 1;
    counts[node] = cur;
    await kv.put(rateKey, '1', { expirationTtl: 86400 });
    await kv.put('feedback:counts', JSON.stringify(counts));
    return json({ ok: true, counts: cur });
  }
  return null;
}
