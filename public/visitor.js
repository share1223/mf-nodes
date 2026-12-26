
// 兼容 /api/nodes 顶层字段：补 e2e 与 speed_mb，供下方排序/显示 cn、推特延迟与速度
(function(){var f=window.fetch;window.fetch=function(u,o){return f(u,o).then(function(r){if(String(u).indexOf('/api/nodes')<0)return r;return r.clone().json().then(function(d){(d.nodes||[]).forEach(function(n){n.e2e=n;n.speed_mb=n.speed_mbps;});return new Response(JSON.stringify(d),{headers:{'content-type':'application/json'}});}).catch(function(){return r;});});};})();
// visitor.js test line
// visitor.js — 按访客 IP 地区推荐节点 + 浏览器端入口连通测试 + 推特可用反馈
(function () {
  'use strict';
  var style = document.createElement('style');
  style.textContent = [
    '#visitor-box{box-sizing:border-box;max-width:100%;overflow:hidden;margin:12px 0;padding:14px;border:1px solid #d0d7de;border-radius:12px;background:#fff;color:#111;overflow-wrap:anywhere}',
    '#visitor-box *{box-sizing:border-box;max-width:100%}',
    '#visitor-box h2{font-size:17px;margin:0 0 6px}',
    '#visitor-box .v-meta{font-size:13px;color:#444;line-height:1.6}',
    '#visitor-box button{cursor:pointer;border:1px solid #bbb;border-radius:8px;background:#f6f8fa;padding:7px 10px;font-size:13px;margin:2px}',
    '#visitor-box button:disabled{opacity:.55;cursor:default}',
    '#visitor-test{background:#1f883d!important;color:#fff;border-color:#1f883d;font-weight:600}',
    '.v-node{display:flex;flex-wrap:wrap;gap:6px;align-items:center;justify-content:space-between;padding:9px 8px;border-top:1px solid #eee}',
    '.v-node .v-main{flex:1 1 220px;min-width:0}',
    '.v-node .v-name{font-weight:600;font-size:14px}',
    '.v-node .v-sub{font-size:12px;color:#555;line-height:1.5;word-break:break-all}',
    '.v-node.v-ok{background:#e9f9ee;border-left:4px solid #1f883d}',
    '.v-node.v-bad{background:#f3f3f3;color:#888;border-left:4px solid #bbb}',
    '.v-badge{font-size:12px;padding:2px 7px;border-radius:999px;background:#eef2f7}',
    '.v-ok .v-badge{background:#c9f2d4}.v-bad .v-badge{background:#e2e2e2}',
    '@media(max-width:640px){#visitor-box{padding:10px}.v-node{flex-direction:column;align-items:stretch}#visitor-box button{flex:1}}'
  ].join('');
  document.head.appendChild(style);
  var box = document.createElement('section');
  box.id = 'visitor-box';
  box.innerHTML = '<h2>按你的地区为你推荐</h2><div class="v-meta" id="v-who">正在识别你的访问地区…</div>' +
    '<div style="margin:8px 0"><button id="visitor-test" type="button">测我这边能不能连</button>' +
    '<span class="v-meta" id="v-status"></span></div>' +
    '<div class="v-meta">说明：这是从你的浏览器对节点入口做的 https 连通测试（3 秒超时），只测入口能否连通，不等于代理已通；最终以导入客户端后能否打开推特/谷歌/油管为准。连通标绿并排前面，连不上标灰。</div>' +
    '<div id="v-list"></div>';
  var anchor = document.querySelector('main') || document.querySelector('.wrap') || document.body;
  if (anchor === document.body) document.body.insertBefore(box, document.body.firstChild);
  else anchor.insertBefore(box, anchor.firstChild);
  var whoEl = box.querySelector('#v-who'), listEl = box.querySelector('#v-list');
  var statusEl = box.querySelector('#v-status'), testBtn = box.querySelector('#visitor-test');
  var nodes = [], counts = {}, isCN = false, tested = false;
  function esc(s){return String(s==null?'':s).replace(/[&<>"']/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
  function num(v){var n=Number(v);return isFinite(n)&&n>0?n:null;}
  function e2e(n){return n.e2e||{};}
  function key(n){return n.host+':'+n.port;}
  function siteMs(n){var e=e2e(n),a=[e.twitter_ms,e.google_ms,e.youtube_ms].map(num).filter(Boolean);return a.length?a.reduce(function(x,y){return x+y;},0)/a.length:null;}
  function baseSort(a,b){
    if (isCN) {
      var pa=(a.cn_probes||0)>=1?0:1, pb=(b.cn_probes||0)>=1?0:1;
      if (pa!==pb) return pa-pb;
      var sa=num(e2e(a).speed_mb)||0, sb=num(e2e(b).speed_mb)||0;
      if (sb!==sa) return sb-sa;
      return (num(a.cn_ms)||1e9)-(num(b.cn_ms)||1e9);
    }
    var ma=siteMs(a), mb=siteMs(b);
    if ((ma==null)!==(mb==null)) return ma==null?1:-1;
    if (ma!=null&&mb!=null&&ma!==mb) return ma-mb;
    return (num(e2e(b).speed_mb)||0)-(num(e2e(a).speed_mb)||0);
  }
  function sortNodes(){
    nodes.sort(function(a,b){
      if (tested) {
        var ra=a._reach===true?0:(a._reach===false?2:1), rb=b._reach===true?0:(b._reach===false?2:1);
        if (ra!==rb) return ra-rb;
        if (ra===0 && a._ms!==b._ms) return a._ms-b._ms;
      }
      return baseSort(a,b);
    });
  }
  function render(){
    if (!nodes.length) { listEl.innerHTML='<div class="v-meta" style="padding:8px 0">暂无可用节点（或需先登录后刷新）。</div>'; return; }
    listEl.innerHTML = nodes.map(function(n,i){
      var e=e2e(n), c=counts[key(n)]||{yes:0,no:0};
      var badge = n._reach===true ? '<span class="v-badge">你这边入口通 '+Math.round(n._ms)+'ms</span>'
        : n._reach===false ? '<span class="v-badge">你这边入口不通/超时</span>' : '<span class="v-badge">未测</span>';
      var sub = esc(n.host)+':'+esc(n.port)
        + (num(n.cn_ms)?' · 国内探针 '+Math.round(n.cn_ms)+'ms':'')
        + (n.cn_probes!=null?' · cn探针通 '+esc(n.cn_probes):'')
        + (num(e.speed_mb)?' · 速度 '+Number(e.speed_mb).toFixed(1)+' MB/s':'')
        + (num(e.twitter_ms)?' · 推特 '+Math.round(e.twitter_ms)+'ms':'')
        + (num(e.google_ms)?' · 谷歌 '+Math.round(e.google_ms)+'ms':'')
        + (num(e.youtube_ms)?' · 油管 '+Math.round(e.youtube_ms)+'ms':'');
      return '<div class="v-node'+(n._reach===true?' v-ok':n._reach===false?' v-bad':'')+'">'
        + '<div class="v-main"><div class="v-name">'+(i+1)+'. '+esc(n.name||key(n))+' '+badge+'</div>'
        + '<div class="v-sub">'+sub+'</div>'
        + '<div class="v-sub">网友反馈：能开推特 '+c.yes+' · 不能 '+c.no+'</div></div>'
        + '<div><button type="button" data-copy="'+i+'">复制节点</button>'
        + '<button type="button" data-fb="yes" data-i="'+i+'">我这边能开推特</button>'
        + '<button type="button" data-fb="no" data-i="'+i+'">不能</button></div></div>';
    }).join('');
  }
  listEl.addEventListener('click', function(ev){
    var b=ev.target.closest('button'); if(!b) return;
    if (b.dataset.copy!=null) {
      var uri=nodes[Number(b.dataset.copy)].uri||'';
      if (navigator.clipboard) navigator.clipboard.writeText(uri).then(function(){b.textContent='已复制';});
      return;
    }
    if (b.dataset.fb) {
      var n=nodes[Number(b.dataset.i)]; b.disabled=true;
      fetch('/api/feedback',{method:'POST',headers:{'content-type':'application/json'},
        body:JSON.stringify({node:key(n),ok:b.dataset.fb==='yes'})})
        .then(function(r){return r.json();}).then(function(d){
          if (d && d.counts) counts[key(n)]=d.counts;
          statusEl.textContent = d && d.error ? d.error : '反馈已记录，谢谢';
          render();
        }).catch(function(){statusEl.textContent='反馈提交失败';b.disabled=false;});
    }
  });
  function probe(n){
    return new Promise(function(resolve){
      var t0=performance.now(), ctrl=('AbortController' in window)?new AbortController():null;
      var timer=setTimeout(function(){if(ctrl)ctrl.abort();},3000);
      fetch('https://'+n.host+':'+n.port+'/',{mode:'no-cors',cache:'no-store',signal:ctrl?ctrl.signal:undefined})
        .then(function(){clearTimeout(timer);n._reach=true;n._ms=performance.now()-t0;resolve();})
        .catch(function(){clearTimeout(timer);n._reach=false;n._ms=performance.now()-t0;resolve();});
    });
  }
  testBtn.addEventListener('click', function(){
    if (!nodes.length) { statusEl.textContent='暂无节点可测'; return; }
    testBtn.disabled=true; var done=0, idx=0;
    statusEl.textContent='正在从你的网络测 '+nodes.length+' 个节点入口…';
    function worker(){
      if (idx>=nodes.length) return Promise.resolve();
      var n=nodes[idx++];
      return probe(n).then(function(){done++;statusEl.textContent='已测 '+done+'/'+nodes.length;return worker();});
    }
    Promise.all([worker(),worker(),worker(),worker(),worker(),worker()]).then(function(){
      tested=true; sortNodes(); render(); testBtn.disabled=false;
      var ok=nodes.filter(function(n){return n._reach;}).length;
      statusEl.textContent='测完：你这边入口通 '+ok+'/'+nodes.length+'，已把通的排前面。最终以导入客户端开推特为准。';
    });
  });
  fetch('/api/whoami',{cache:'no-store'}).then(function(r){return r.json();}).then(function(w){
    isCN = (w.country==='CN');
    var place=[w.country,w.region,w.city].filter(Boolean).join(' / ')||'未知地区';
    whoEl.textContent='你的访问 IP：'+(w.ip||'未知')+' · 地区：'+place+(w.asOrganization?' · 运营商：'+w.asOrganization:(w.asn?' · ASN：'+w.asn:''))
      +'。'+(isCN?'已按国内访客排序：cn 探针通的优先、速度快的在前。':'已按海外访客排序：推特/谷歌/油管延迟低的在前。')
      +'（仅用于本次推荐，不存日志）';
    sortNodes(); render();
  }).catch(function(){whoEl.textContent='地区识别失败，已按默认顺序显示。';});
  Promise.all([
    fetch('/api/nodes',{cache:'no-store'}).then(function(r){return r.ok?r.json():null;}).catch(function(){return null;}),
    fetch('/api/feedback',{cache:'no-store'}).then(function(r){return r.ok?r.json():null;}).catch(function(){return null;})
  ]).then(function(res){
    var d=res[0];
    nodes = d ? ((d.e2e&&d.e2e.nodes)||d.nodes||[]) : [];
    if (res[1] && res[1].counts) counts=res[1].counts;
    sortNodes(); render();
  });
})();
