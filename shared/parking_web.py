# 功能：管理端内置手机查询网页（端口8899）：3D 停车场沙盘实时显示车位占用、推荐车位、入口/出口闸机动作和车辆，
#       再查车牌停车时长/费用/车位。浅色 Material 风格，单页布局，手机与电脑都能打开。
# 运行环境：行空板M10 Python3.7+标准库http.server，无第三方依赖；手机与管理端连同一热点，浏览器访问 http://管理端IP:8899。
# 接口：/ 网页；/api/query?plate=京A88888；/api/lot 实时车位+推荐+闸机状态；/three.min.js 3D 组件。均只读，不能控制闸机。
import json
import threading
from urllib.parse import urlparse, parse_qs
from parking_sandbox import SANDBOX_CSS, SANDBOX_HTML, SANDBOX_JS, THREE_JS

try:
    from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
except ImportError:  # Python<3.7
    from http.server import HTTPServer as ThreadingHTTPServer, BaseHTTPRequestHandler

PAGE = r'''<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<meta name="theme-color" content="#F6F7F6">
<title>智能停车系统 · 手机查询</title><style>
:root{
  color-scheme:light;
  --primary:#17695B;--on-primary:#fff;--primary-container:#DEEEE9;--on-primary-container:#0F3D35;
  --surface:#F6F7F6;--card:#fff;--control:#F1F3F2;--ink:#1B1F1E;--ink-2:#5F6A67;
  --line:#E5EAE7;--outline:#B8C0BD;
  --free-bg:#DEEEE9;--free-ink:#12503F;--occ-bg:#F6E5E2;--occ-ink:#7A2A21;
  --unk-bg:#EEF1F0;--unk-ink:#5F6A67;
  --radius:26px;
}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
html{-webkit-text-size-adjust:100%}
body{margin:0;background:var(--surface);color:var(--ink);
  font:400 15px/1.55 Roboto,"Segoe UI",system-ui,-apple-system,"PingFang SC","Microsoft YaHei",sans-serif;
  -webkit-font-smoothing:antialiased;min-height:100vh}
svg{display:inline-block;vertical-align:middle;flex:none}
.wrap{max-width:1020px;margin:0 auto;padding:16px 16px 40px}
/* 模块边缘用超椭圆（squircle）圆角，非普通圆弧拼接；不支持的浏览器自动回退为普通圆角 */
.card,.stat,.chip,.status,.btn,.field input,.field select,.logo,.next-rec,.guide{corner-shape:squircle}
.top{display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:14px}
.brand{display:flex;align-items:center;gap:12px;min-width:0}
.logo{width:42px;height:42px;border-radius:14px;background:var(--primary);color:#fff;display:grid;place-items:center;flex:none}
h1{font-size:20px;line-height:1.25;margin:0;font-weight:600;letter-spacing:.3px}
.sub{font-size:12px;color:var(--ink-2);line-height:1.6}
.status{display:flex;align-items:center;gap:6px;height:30px;padding:0 11px;border-radius:9px;background:var(--primary-container);
  color:var(--on-primary-container);font-size:12px;font-weight:500;white-space:nowrap;flex:none}
.dot{width:6px;height:6px;border-radius:50%;background:var(--primary)}
.dot.off{background:#9AA5A1}
.grid{display:grid;gap:14px;grid-template-columns:1fr;grid-template-areas:"lot" "rec" "query"}
#lotCard{grid-area:lot}#recCard{grid-area:rec}#queryCard{grid-area:query}
.card{background:var(--card);border:1px solid var(--line);border-radius:var(--radius);padding:18px;
  box-shadow:0 6px 22px rgba(20,28,25,.05);min-width:0}
.head{display:flex;align-items:flex-start;justify-content:space-between;gap:10px}
h2{font-size:16px;font-weight:600;margin:0;letter-spacing:.2px}
.free{display:flex;align-items:baseline;gap:3px;color:var(--ink-2);font-size:12px;white-space:nowrap}
.free b{font-size:24px;color:var(--primary);font-weight:600;margin:0 2px;font-variant-numeric:tabular-nums}
.segbar{display:flex;gap:2px;height:6px;margin:14px 0 4px}
.segbar i{display:block;border-radius:3px;min-width:0}
.sf{background:var(--primary)}.so{background:#B05A4E}.su{background:#D6DCD9}
.legend{display:flex;flex-wrap:wrap;gap:12px;font-size:11.5px;color:var(--ink-2)}
.legend span{display:inline-flex;align-items:center;gap:5px}
.legend i{width:8px;height:8px;border-radius:2px;display:inline-block}
.lf{background:#86efac}.lo{background:#f07a70}.lu{background:#cbd5e1}.lr{background:transparent;border:2px solid #F59E0B}
#lotSub{margin:10px 0 0}
.rec{background:linear-gradient(160deg,#fff 35%,#F2FAF7 100%);overflow:hidden}
.rec-head{display:flex;align-items:center;justify-content:space-between;gap:10px}
.eyebrow{display:flex;align-items:center;gap:6px;font-size:12.5px;font-weight:600;letter-spacing:.6px;color:var(--primary)}
.chip{display:inline-flex;align-items:center;height:26px;padding:0 10px;border-radius:9px;font-size:12px;font-weight:500;white-space:nowrap}
.chip.zone{background:var(--control);color:var(--ink-2)}
.chip.soft{background:var(--control);color:var(--ink-2)}
.chip.ok{background:var(--primary-container);color:var(--on-primary-container)}
.rec-main{display:flex;align-items:flex-end;justify-content:space-between;gap:14px;margin-top:10px}
.slot-big{font-size:64px;font-weight:600;line-height:.95;letter-spacing:-1px;color:var(--primary);font-variant-numeric:tabular-nums}
.rec-meta{display:flex;flex-direction:column;align-items:flex-end;gap:5px;text-align:right;padding-bottom:6px;min-width:0}
.reason{font-size:14px;font-weight:500}
.rec-note{margin-top:10px}
.fields{display:flex;gap:8px;margin-top:16px}
.field{position:relative;flex:1;min-width:0}
.field.sel{flex:0 0 92px}
.field label{position:absolute;top:-8px;left:11px;background:var(--card);padding:0 4px;font-size:11px;line-height:16px;color:var(--ink-2);z-index:1;letter-spacing:.2px}
.field input,.field select{width:100%;height:54px;border:1px solid var(--outline);border-radius:10px;background:transparent;
  color:var(--ink);font:inherit;padding:0 13px;outline:none}
.field input{font-size:20px;font-weight:500;letter-spacing:1.5px;text-transform:uppercase}
.field select{appearance:none;-webkit-appearance:none;-moz-appearance:none;padding:0 32px 0 13px;font-size:18px;font-weight:500;cursor:pointer}
.field .chev{position:absolute;right:9px;top:50%;transform:translateY(-50%);width:18px;height:18px;color:var(--ink-2);pointer-events:none}
.field input:focus,.field select:focus{border-color:var(--primary);box-shadow:inset 0 0 0 1px var(--primary)}
.btn{margin-top:14px;width:100%;height:48px;border:0;border-radius:24px;background:var(--primary);color:var(--on-primary);
  font:inherit;font-size:15px;font-weight:500;letter-spacing:.4px;display:flex;align-items:center;justify-content:center;gap:8px;cursor:pointer}
.btn:active{opacity:.9}
.result{margin-top:16px;border-top:1px solid var(--line);padding-top:14px}
.result-head{display:flex;align-items:center;justify-content:space-between;gap:10px}
.plate{font-size:23px;font-weight:600;letter-spacing:1px;font-variant-numeric:tabular-nums}
.badges{display:flex;gap:6px;flex-wrap:wrap}
.divider{height:1px;background:var(--line);margin:14px 0}
.label{font-size:11.5px;color:var(--ink-2);letter-spacing:.2px;line-height:1.4}
.dur{font-size:36px;font-weight:600;line-height:1.15;letter-spacing:.3px;margin-top:2px;font-variant-numeric:tabular-nums}
.stats{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-top:14px}
.stat{background:var(--control);border-radius:12px;padding:10px 12px}
.stat .val{font-size:18px;font-weight:500;margin-top:3px;font-variant-numeric:tabular-nums}
.guide{display:flex;align-items:center;gap:8px;margin-top:12px;padding:11px 12px;border-radius:12px;background:var(--primary-container);color:var(--on-primary-container)}
.guide .label{color:inherit;opacity:.8}
.guide b{margin-left:auto;font-size:21px;font-weight:600;letter-spacing:.5px}
.guide b.small{font-size:16px;font-weight:500;letter-spacing:0}
.guide.neutral{background:var(--control);color:var(--ink)}
.tip{margin:12px 0 0;font-size:12px;color:var(--ink-2);line-height:1.6}
.empty{padding:14px 0 4px;color:var(--ink-2);font-size:13px}
.rule{margin:12px 0 0;font-size:11px;line-height:1.6}
.next-rec{margin-top:14px;padding:12px 14px;border-radius:14px;background:var(--primary-container);color:var(--on-primary-container)}
.next-rec .label,.next-rec .sub{color:var(--on-primary-container);opacity:.85}
.next-slot{font-size:24px;font-weight:600;margin-top:2px}
.foot{margin:18px 6px 0;text-align:center;font-size:11px;color:var(--ink-2);opacity:.85}
@media (max-width:420px){
  .slot{height:58px}.slot-big{font-size:54px}.plate{font-size:21px}
}
@media (min-width:860px){
  .grid{grid-template-columns:1.06fr .94fr;grid-template-areas:"lot query" "rec query";align-items:start}
}
</style><style>__SANDBOX_CSS__</style></head><body>
<svg width="0" height="0" style="position:absolute" aria-hidden="true">
  <symbol id="i-park" viewBox="0 0 24 24"><path fill="currentColor" d="M13 3H6v18h2v-6h5c2.21 0 4-1.79 4-4s-1.79-4-4-4zm0 6H8V5h5c1.1 0 2 .9 2 2s-.9 2-2 2z"/></symbol>
  <symbol id="i-spark" viewBox="0 0 24 24"><path fill="currentColor" d="M19 9l1.25-2.75L23 5l-2.75-1.25L19 1l-1.25 2.75L15 5l2.75 1.25L19 9zm-7.5.5L9 4 6.5 9.5 1 12l5.5 2.5L9 20l2.5-5.5L17 12l-5.5-2.5zM19 15l-1.25 2.75L15 19l2.75 1.25L19 23l1.25-2.75L23 19l-2.75-1.25L19 15z"/></symbol>
  <symbol id="i-search" viewBox="0 0 24 24"><path fill="currentColor" d="M15.5 14h-.79l-.28-.27A6.47 6.47 0 0 0 16 9.5 6.5 6.5 0 1 0 9.5 16c1.61 0 3.09-.59 4.23-1.57l.27.28v.79l5 4.99L20.49 19l-4.99-5zm-6 0C7.01 14 5 11.99 5 9.5S7.01 5 9.5 5 14 7.01 14 9.5 11.99 14 9.5 14z"/></symbol>
  <symbol id="i-chev" viewBox="0 0 24 24"><path fill="currentColor" d="M7.41 8.59L12 13.17l4.59-4.58L18 10l-6 6-6-6 1.41-1.41z"/></symbol>
</svg>
<div class="wrap">
  <header class="top">
    <div class="brand">
      <div class="logo"><svg width="22" height="22"><use href="#i-park"/></svg></div>
      <div><h1>智能停车系统</h1><div class="sub">手机查询 · 实时车位</div></div>
    </div>
    <div class="status" id="status"><i class="dot"></i>读取中</div>
  </header>
  <div class="grid">
    <section class="card" id="lotCard">
      <div class="head"><h2>停车场车位</h2><div class="free"><span>空闲</span><b id="freeCount">—</b><span id="totalCount"></span></div></div>
      <div class="segbar" id="segbar"></div>
      __SANDBOX_HTML__
      <div class="legend"><span><i class="lf"></i>空闲</span><span><i class="lo"></i>占用</span><span><i class="lu"></i>未知</span><span><i class="lr"></i>推荐车位</span></div>
      <p class="sub" id="lotSub">正在读取车位数据…</p>
    </section>
    <section class="card rec" id="recCard">
      <div class="rec-head"><div class="eyebrow"><svg width="16" height="16"><use href="#i-spark"/></svg>AI 智能推荐</div><span class="chip zone" id="recZone">—</span></div>
      <div class="rec-main"><div class="slot-big" id="recSlot">—</div><div class="rec-meta"><div class="reason" id="recReason">正在计算…</div></div></div>
      <div class="sub rec-note" id="recNote"></div>
    </section>
    <section class="card query" id="queryCard">
      <h2>查我的车</h2>
      <div class="fields">
        <div class="field sel"><label for="pv">省份</label><select id="pv" aria-label="车牌省份"></select><svg class="chev" width="18" height="18"><use href="#i-chev"/></svg></div>
        <div class="field"><label for="pn">车牌号码</label><input id="pn" maxlength="7" placeholder="A88888" aria-label="车牌号码" autocomplete="off"></div>
      </div>
      <button class="btn" id="go" type="button"><svg width="19" height="19"><use href="#i-search"/></svg>查询</button>
      <div id="qr"></div>
      <p class="rule" id="rule"></p>
    </section>
  </div>
  <p class="foot">网页只读取数据，不能抬杆或修改记录</p>
</div>
<script>
window.addEventListener('error', function (e) {
  var ls = document.getElementById('loadSub');
  if (ls && !document.getElementById('loading').classList.contains('done')) {
    ls.textContent = '3D 初始化失败：' + (e.message || '未知错误');
    ls.classList.add('err');
  }
});
</script>
<script src="/three.min.js"></script>
<script>__SANDBOX_JS__</script>
<script>
const $=s=>document.querySelector(s);
const esc=v=>String(v==null?'':v).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const PROVINCES='京津冀晋蒙辽吉黑沪苏浙皖闽赣鲁豫鄂湘粤桂琼渝川贵云藏陕甘青宁新';
for(const c of PROVINCES)$('#pv').insertAdjacentHTML('beforeend','<option>'+c+'</option>');
const get=u=>fetch(u,{cache:'no-store'}).then(r=>{if(!r.ok)throw new Error(r.status);return r.json();});
let qtimer=null;
function paintLot(d){
  const slots=d.slots||[];
  const free=slots.filter(s=>s.v===false).length,occ=slots.filter(s=>s.v===true).length,unk=slots.length-free-occ;
  const rec=d.recommend||{},online=!!d.online;
  $('#status').innerHTML='<i class="dot'+(online?'':' off')+'"></i>'+(online?'车位在线':'检测端离线');
  $('#freeCount').textContent=online?free:'—';
  $('#totalCount').textContent=slots.length?'/'+slots.length:'';
  $('#segbar').innerHTML=(free?'<i class="sf" style="flex:'+free+'"></i>':'')+(occ?'<i class="so" style="flex:'+occ+'"></i>':'')+(unk?'<i class="su" style="flex:'+unk+'"></i>':'');
  if(window.ParkingSandbox)window.ParkingSandbox.updateLot(d);
  $('#lotSub').textContent=online?('占用 '+occ+(unk?(' · 未知 '+unk):'')+' · 车位与车辆每 1 秒刷新 · 可拖拽旋转'):'车位检测端离线，画面中的车位状态未知';
  if(rec.slot){
    $('#recZone').textContent=(rec.zone||'')+' 区';
    $('#recSlot').textContent=rec.slot;
    $('#recReason').textContent=rec.reason||'';
    const notes=[];
    if(typeof rec.available==='number')notes.push('该区域还剩 '+rec.available+' 个可用空位');
    notes.push('推荐会随车位变化自动更新');
    $('#recNote').textContent=notes.join(' · ');
  }else{
    $('#recZone').textContent='—';
    $('#recSlot').textContent='—';
    $('#recReason').textContent=rec.reason||(online?'暂无可确认的空位':'车位检测端离线');
    $('#recNote').textContent=online?'':'请检查检测端电源与网络';
  }
}
function lot(){
  get('/api/lot').then(d=>{
    $('#rule').textContent=d.rule||'';
    paintLot(d);
    setTimeout(lot,1000);
  }).catch(()=>{
    $('#status').innerHTML='<i class="dot off"></i>连接断开';
    $('#lotSub').textContent='无法连接管理端，请确认与停车场连在同一个热点';
    setTimeout(lot,3000);
  });
}
function query(){
  clearTimeout(qtimer);
  const p=$('#pv').value+$('#pn').value.trim().toUpperCase();
  if(p.length<7){$('#qr').innerHTML='<div class="empty">请输入完整车牌</div>';return;}
  get('/api/query?plate='+encodeURIComponent(p)).then(d=>{
    let h='<div class="result">';
    if(d.found){
      h+='<div class="result-head"><div class="plate">'+esc(d.plate)+'</div><div class="badges">'+(d.member?'<span class="chip soft">会员</span>':'')+'<span class="chip '+(d.status==='在场'?'ok':'soft')+'">'+esc(d.status)+'</span></div></div>';
      h+='<div class="divider"></div><div class="label">停车时长</div><div class="dur">'+esc(d.duration||'--')+'</div>';
      h+='<div class="stats"><div class="stat"><div class="label">'+(d.status==='在场'?'当前应付':'已结算')+'</div><div class="val">¥ '+esc(d.fee)+'</div></div>';
      h+='<div class="stat"><div class="label">入场时间</div><div class="val">'+esc(d.entry_time||'--')+'</div></div>';
      h+='</div>';
      if(d.status==='在场')h+='<div class="guide"><span class="label">入场推荐车位</span><b>'+esc(d.guide||'未记录')+'</b></div>';
      else h+='<div class="guide neutral"><span class="label">出场时间</span><b class="small">'+esc(d.exit_time||'--')+'</b></div>';
      if(d.tip)h+='<p class="tip">'+esc(d.tip)+'</p>';
    }else{
      h+='<div class="result-head"><div class="plate">'+esc(d.plate||p)+'</div><div class="badges">'+(d.member?'<span class="chip soft">会员</span>':'')+'</div></div>';
      h+='<p class="tip">没有查到这辆车的入场记录。若刚入场，请稍等几秒再查；也可以直接查看上方车位。</p>';
    }
    h+='</div>';
    if(d.recommend&&d.recommend.slot){
      h+='<div class="next-rec"><div class="label">若现在停车，AI 推荐</div><div class="next-slot">'+esc(d.recommend.slot)+'</div><div class="sub">'+esc((d.recommend.zone?d.recommend.zone+'区 · ':'')+(d.recommend.reason||''))+'</div></div>';
    }
    $('#qr').innerHTML=h;
    if(d.found&&d.status==='在场')qtimer=setTimeout(query,3000);
  }).catch(()=>{$('#qr').innerHTML='<div class="empty">连接管理端失败，请稍后再试</div>';});
}
$('#go').onclick=query;
$('#pn').onkeydown=e=>{if(e.key==='Enter')query();};
lot();
</script></body></html>'''

PAGE = (PAGE
        .replace('__SANDBOX_CSS__', SANDBOX_CSS)
        .replace('__SANDBOX_HTML__', SANDBOX_HTML)
        .replace('__SANDBOX_JS__', SANDBOX_JS))


def make_handler(query, lot):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass  # keep the board's console quiet

        def _send(self, code, body, kind):
            data = body.encode('utf-8')
            self.send_response(code)
            self.send_header('Content-Type', kind)
            self.send_header('Content-Length', str(len(data)))
            self.send_header('Cache-Control', 'no-store')
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            url = urlparse(self.path)
            args = parse_qs(url.query)
            try:
                if url.path in ('/', '/index.html'):
                    return self._send(200, PAGE, 'text/html; charset=utf-8')
                if url.path == '/three.min.js':
                    return self._send(200, THREE_JS, 'application/javascript; charset=utf-8')
                if url.path == '/api/query':
                    result = query((args.get('plate') or [''])[0][:12])
                elif url.path == '/api/lot':
                    result = lot()
                else:
                    return self._send(404, '{"error":"not found"}', 'application/json')
                self._send(200, json.dumps(result, ensure_ascii=False), 'application/json; charset=utf-8')
            except Exception as exc:  # a bad request must never stop the management end
                self._send(500, json.dumps({'error': type(exc).__name__}), 'application/json')
    return Handler


def start_web(port, query, lot, log=print):
    """后台线程启动网页服务；端口被占用时只记录日志，不影响管理端主程序。"""
    try:
        server = ThreadingHTTPServer(('0.0.0.0', port), make_handler(query, lot))
    except OSError as exc:
        log('WEB start failed on %s: %s' % (port, type(exc).__name__))
        return None
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log('WEB phone query at port %s' % port)
    return server
