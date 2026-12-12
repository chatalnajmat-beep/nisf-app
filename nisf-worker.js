/**
 * نِصْف — الخادم (Cloudflare Worker + Durable Objects)
 * ------------------------------------------------------------------
 *  /            ← الموقع (ملفات ثابتة)
 *  /ws?mode=queue ← طابور الانتظار
 *  /ws?room=ID    ← غرفة ثنائية
 *
 *  لا حسابات · لا قاعدة بيانات دائمة · لا صور محفوظة
 *  الغرفة تُمسح نفسها بعد الجولة.
 */

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    // ── دولة الزائر من اتصاله (بدون تخزين IP) ──
    const cc = (request.cf && request.cf.country) || 'XX';

    if (url.pathname === '/ws') {
      const up = (request.headers.get('Upgrade') || '').toLowerCase();
      if (up !== 'websocket') return new Response('expected websocket', { status: 426 });

      const room = url.searchParams.get('room');

      if (room) {
        // غرفة جولة
        const stub = env.ROOMS.get(env.ROOMS.idFromName(room));
        const u = new URL('https://room/ws');
        u.searchParams.set('room', room);
        u.searchParams.set('cc', cc);
        return stub.fetch(new Request(u.toString(), request));
      }

      // الطابور
      const stub = env.QUEUE.get(env.QUEUE.idFromName('lobby'));
      const u = new URL('https://queue/ws');
      u.searchParams.set('cc', cc);
      return stub.fetch(new Request(u.toString(), request));
    }

    if (url.pathname === '/api/ping') return Response.json({ ok: true });

    // الموقع نفسه
    if (env.ASSETS) return env.ASSETS.fetch(request);
    if (APP_HTML) return new Response(APP_HTML, { headers: { 'content-type': 'text/html; charset=utf-8' } });
    return new Response('not found', { status: 404 });
  }
};

let APP_HTML = null; // تُملأ في النسخة الملف الواحد

/* ══════════════════════════════════════════════════════════════
   الطابور: يستقبل المنتظرين ويضم كل اثنين في غرفة
   ══════════════════════════════════════════════════════════════ */
export class Queue {
  constructor(state, env) {
    this.state = state;
    this.env = env;
  }

  async fetch(request) {
    if ((request.headers.get('Upgrade') || '').toLowerCase() !== 'websocket') {
      return new Response('ws only', { status: 426 });
    }
    const url = new URL(request.url);
    const cc = url.searchParams.get('cc') || 'XX';

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    this.state.acceptWebSocket(server);          // Hibernation API → بدون استهلاك وقت
    server.serializeAttachment({ role: 'waiting', cc, at: Date.now() });

    // ابحث عن منتظر حقيقي غيري
    const waiting = this.state.getWebSockets().filter((ws) => {
      if (ws === server) return false;
      const a = safeAttachment(ws);
      return a && a.role === 'waiting';
    });

    if (waiting.length) {
      const other = waiting[0];
      const oa = safeAttachment(other) || {};
      const room = crypto.randomUUID().slice(0, 8);

      other.serializeAttachment({ role: 'paired', room, cc: oa.cc || 'XX' });
      server.serializeAttachment({ role: 'paired', room, cc });

      send(other, { t: 'go', room, cc });        // للشخص الأول: دولة الطرف الثاني
      send(server, { t: 'go', room, cc: oa.cc || 'XX' });
    } else {
      send(server, { t: 'waiting' });
    }

    return new Response(null, { status: 101, webSocket: client });
  }

  webSocketMessage(ws, msg) {
    if (String(msg) === 'cancel') {
      try { ws.close(1000, 'cancel'); } catch (e) {}
    }
  }
  webSocketClose() {}
  webSocketError() {}
}

/* ══════════════════════════════════════════════════════════════
   الغرفة: شخصان · نصفان · جولة واحدة ثم تمسح نفسها
   ══════════════════════════════════════════════════════════════ */
export class Room {
  constructor(state, env) {
    this.state = state;
    this.env = env;
  }

  async fetch(request) {
    if ((request.headers.get('Upgrade') || '').toLowerCase() !== 'websocket') {
      return new Response('ws only', { status: 426 });
    }
    const url = new URL(request.url);
    const cc = url.searchParams.get('cc') || 'XX';

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    this.state.acceptWebSocket(server);
    server.serializeAttachment({ cc, at: Date.now() });

    // أول شخص يدخل ينتظر · ثاني شخص يبدأ الجولة
    const sockets = this.state.getWebSockets();
    if (sockets.length >= 2) {
      const started = await this.state.storage.get('started');
      if (!started) {
        await this.state.storage.put('started', Date.now());
        await this.state.storage.setAlarm(Date.now() + 10 * 60 * 1000); // تنظيف احتياطي
        for (const s of sockets) {
          const a = safeAttachment(s) || {};
          const other = sockets.find((x) => x !== s);
          const oa = other ? safeAttachment(other) || {} : {};
          send(s, { t: 'start', secs: 50, you: a.cc || 'XX', partner: oa.cc || 'XX' });
        }
      } else {
        send(server, { t: 'start', secs: 50, cc });
      }
    } else {
      send(server, { t: 'alone' });
    }

    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, raw) {
    let m;
    try { m = JSON.parse(raw); } catch (e) { return; }

    let a = safeAttachment(ws) || {};
    if (!a.id) {
      a.id = crypto.randomUUID().slice(0, 6);
      try { ws.serializeAttachment(a); } catch (e) {}
    }
    const key = 'img:' + a.id;

    if (m.t === 'half' && typeof m.img === 'string' && m.img.length < 1_200_000) {
      await this.state.storage.put(key, m.img);
      await this.state.storage.setAlarm(Date.now() + 10 * 60 * 1000);

      const all = await this.state.storage.list({ prefix: 'img:' });
      if (all.size >= 2) await this.reveal();
    }

    if (m.t === 'face') {
      this.broadcast({ t: 'face', f: String(m.f || '').slice(0, 4) });
    }
  }

  async reveal() {
    const imgs = await this.state.storage.list({ prefix: 'img:' });
    const values = [...imgs.entries()].map(([k, v]) => ({ k, v }));
    const sockets = this.state.getWebSockets();

    for (const s of sockets) {
      const a = safeAttachment(s) || {};
      const mineKey = 'img:' + a.id;
      const mine = imgs.get(mineKey) || null;
      const theirs = (values.find((x) => x.k !== mineKey) || {}).v || null;
      send(s, { t: 'reveal', mine, theirs });
    }
  }

  broadcast(obj) {
    for (const s of this.state.getWebSockets()) send(s, obj);
  }

  async alarm() {
    // تنظيف: لا نحتفظ بأي شي
    await this.state.storage.deleteAll();
  }

  webSocketClose() {}
  webSocketError() {}
}

/* ── مساعدات ── */
function safeAttachment(ws) {
  try { return ws.deserializeAttachment(); } catch (e) { return null; }
}
function send(ws, obj) {
  try { ws.send(JSON.stringify(obj)); } catch (e) {}
}

/* ══ الموقع مدمج داخل الملف (نسخة الجوال) ══ */
APP_HTML = `<!doctype html>
<html lang="ar" dir="rtl">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, maximum-scale=1, user-scalable=no">
<title>نِصْف — اثنان، ورقة واحدة</title>
<link rel="icon" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'%3E%3Crect width='100' height='100' rx='24' fill='%23F8F5EF'/%3E%3Cpath d='M50 18a32 32 0 0 0 0 64' fill='none' stroke='%2317171E' stroke-width='9' stroke-linecap='round'/%3E%3Cpath d='M50 18a32 32 0 0 1 0 64' fill='none' stroke='%23FF5A52' stroke-width='9' stroke-linecap='round'/%3E%3C/svg%3E">
<style>
  :root{
    --paper:#f8f5ef; --ink:#17171e; --accent:#ff5a52; --accent-2:#2b6cee;
    --muted:#8d8d99; --card:#fffdf9; --line:#e3ddd1;
  }
  *{box-sizing:border-box; -webkit-tap-highlight-color:transparent}
  html,body{margin:0;padding:0}
  body{
    font-family:"Segoe UI",system-ui,-apple-system,"Noto Sans Arabic","Tahoma",sans-serif;
    color:var(--ink);
    background:
      radial-gradient(120% 70% at 50% -10%, #ffffff 0%, #f6f2ea 45%, #ece6da 100%);
    min-height:100dvh; overflow-x:hidden;
  }
  .wrap{max-width:560px;margin:0 auto;padding:18px 16px 28px;width:100%}
  .screen{display:none;flex-direction:column;min-height:100dvh}
  .screen.active{display:flex}
  .wrap{padding-bottom:calc(28px + env(safe-area-inset-bottom))}
  body{touch-action:manipulation}

  .steps{display:flex;flex-direction:column;gap:9px;margin:24px 0 18px}
  .step{display:flex;align-items:center;gap:12px;background:var(--card);
    border:1.5px solid var(--line);border-radius:16px;padding:12px 14px;font-size:13.5px;color:#4d4a44}
  .step b{width:26px;height:26px;border-radius:50%;background:var(--ink);color:#fff;
    display:grid;place-items:center;font-size:12.5px;flex:0 0 auto;font-weight:700}

  .live{display:flex;align-items:center;justify-content:center;gap:8px;
    font-size:12.5px;color:var(--muted);margin-bottom:14px}
  .dot{width:8px;height:8px;border-radius:50%;background:#30a46c;animation:live 1.9s infinite}
  @keyframes live{0%{box-shadow:0 0 0 0 rgba(48,164,108,.55)}70%{box-shadow:0 0 0 9px rgba(48,164,108,0)}100%{box-shadow:0 0 0 0 rgba(48,164,108,0)}}

  .pbar{height:4px;border-radius:99px;background:#e7e0d3;overflow:hidden;margin:-2px 0 10px}
  .pbar i{display:block;height:100%;width:100%;background:var(--ink);border-radius:99px;
    transition:width .9s linear, background .3s}
  .pbar i.warn{background:var(--accent)}

  /* ══ العلامة ══ */
  .mark{width:62px;height:44px;position:relative;margin:0 auto 14px}
  .mark i{position:absolute;top:0;width:30px;height:44px;border-radius:14px;display:block}
  .mark i:first-child{right:0;background:var(--ink)}
  .mark i:last-child{left:0;background:var(--accent);opacity:.92}

  h1{font-size:44px;margin:0 0 6px;letter-spacing:-1px;text-align:center}
  .lead{font-size:15px;color:var(--muted);text-align:center;margin:0 0 4px;line-height:1.7}
  .tiny{font-size:12px;color:var(--muted);text-align:center;line-height:1.8}

  .btn{
    border:0;border-radius:999px;padding:16px 26px;font-size:17px;font-weight:700;
    font-family:inherit;cursor:pointer;transition:.18s transform,.18s box-shadow;
    background:var(--ink);color:#fff;box-shadow:0 10px 24px -10px rgba(0,0,0,.5)
  }
  .btn:active{transform:scale(.97)}
  .btn.accent{background:var(--accent);box-shadow:0 12px 28px -10px rgba(255,90,82,.85)}
  .btn.ghost{background:transparent;color:var(--ink);box-shadow:none;border:1.5px solid var(--line)}
  .btn.block{width:100%}

  /* ══ البحث ══ */
  .finder{flex:1;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:22px}
  .rings{position:relative;width:170px;height:170px}
  .rings span{
    position:absolute;inset:0;border-radius:50%;border:2px solid var(--accent);
    animation:pulse 2.4s ease-out infinite;opacity:0
  }
  .rings span:nth-child(2){animation-delay:.8s}
  .rings span:nth-child(3){animation-delay:1.6s}
  .rings b{position:absolute;inset:52px;border-radius:50%;background:var(--card);
    border:1.5px solid var(--line);display:flex;align-items:center;justify-content:center;font-size:34px}
  @keyframes pulse{0%{transform:scale(.55);opacity:.9}100%{transform:scale(1.35);opacity:0}}
  .match{font-size:15px;color:var(--muted);text-align:center;line-height:1.9}
  .match b{color:var(--ink);font-size:17px;display:block;margin-bottom:2px}

  /* ══ الرسم ══ */
  .topbar{display:flex;align-items:center;gap:10px;margin-bottom:10px}
  .timer{
    font-variant-numeric:tabular-nums;font-weight:800;font-size:19px;
    background:var(--card);border:1.5px solid var(--line);border-radius:999px;
    padding:8px 16px;min-width:86px;text-align:center
  }
  .timer.warn{color:var(--accent);border-color:#ffd6d3}
  .who{margin-inline-start:auto;font-size:12.5px;color:var(--muted);text-align:left;line-height:1.5}

  .sheet{
    position:relative;width:100%;aspect-ratio:1/1;border-radius:20px;overflow:hidden;
    background:#fff;border:1.5px solid var(--line);
    box-shadow:0 18px 40px -26px rgba(0,0,0,.55);
    touch-action:none;isolation:isolate;overscroll-behavior:contain;
  }
  #board{display:block;width:100%;height:100%;touch-action:none;cursor:crosshair;
    will-change:transform;contain:paint;user-select:none;-webkit-user-select:none}

  .sheet.fillmode{box-shadow:0 0 0 2.5px var(--accent), 0 18px 40px -26px rgba(0,0,0,.55)}
  .sheet.fillmode #board{cursor:copy}

  .veil{
    position:absolute;top:0;bottom:0;right:0;width:50%;
    background:
      repeating-linear-gradient(45deg,rgba(0,0,0,.045) 0 10px,transparent 10px 20px),
      linear-gradient(180deg,#f4efe5,#eae3d6);
    display:flex;flex-direction:column;align-items:center;justify-content:center;gap:8px;
    border-inline-start:2px dashed rgba(0,0,0,.13);pointer-events:none
  }
  .veil .lock{font-size:26px;opacity:.5}
  .veil .vt{font-size:12.5px;color:#7b7466;text-align:center;line-height:1.7;padding:0 16px;font-weight:600}

  .toolbar{
    display:flex;align-items:center;gap:8px;margin-top:12px;flex-wrap:wrap;
    background:var(--card);border:1.5px solid var(--line);border-radius:18px;padding:10px
  }
  .sw{width:30px;height:30px;border-radius:50%;border:2.5px solid #fff;
    box-shadow:0 0 0 1.5px var(--line);cursor:pointer;transition:.15s}
  .sw.on{transform:scale(1.18);box-shadow:0 0 0 2.5px var(--ink)}
  .sep{width:1px;height:24px;background:var(--line);margin:0 2px}
  .sz{width:34px;height:34px;border-radius:10px;background:#f1ece2;border:1.5px solid transparent;
    display:grid;place-items:center;cursor:pointer}
  .sz.on{background:#fff;border-color:var(--ink)}
  .sz i{display:block;border-radius:50%;background:var(--ink)}
  .ib{width:34px;height:34px;border-radius:10px;background:#f1ece2;border:0;font-size:16px;
    cursor:pointer;font-family:inherit}
  .ib.on{background:var(--ink);color:#fff}

  /* ══ الكشف ══ */
  .revealHead{text-align:center;margin-bottom:12px}
  .revealHead h2{font-size:26px;margin:0 0 4px}
  .revealHead p{margin:0;color:var(--muted);font-size:13.5px}

  .pair{position:relative;width:100%;aspect-ratio:1/1;border-radius:20px;overflow:hidden;
    background:#fff;border:1.5px solid var(--line);
    box-shadow:0 22px 50px -28px rgba(0,0,0,.6);display:flex;
    direction:ltr}   /* مهم: يمنع الـRTL من قلب النصفين — يسار = أنت */
  .pair canvas{display:block;width:50%;height:100%;transition:transform .85s cubic-bezier(.2,.85,.15,1),opacity .6s}
  .pair .L{transform:translateX(130%);opacity:0}
  .pair .R{transform:translateX(-130%);opacity:0}
  .pair.in .L,.pair.in .R{transform:translateX(0);opacity:1}
  .contest{position:absolute;top:0;bottom:0;left:50%;width:2px;background:rgba(0,0,0,.14)}

  .meta{display:flex;align-items:center;justify-content:space-between;margin-top:12px;
    font-size:12.5px;color:var(--muted)}
  .meta span{padding:6px 12px;background:var(--card);border:1.5px solid var(--line);border-radius:999px}

  .seg{display:flex;gap:0;margin-top:10px;background:#efe9de;border-radius:999px;padding:4px}
  .seg button{flex:1;border:0;background:transparent;font-family:inherit;font-size:12.5px;
    font-weight:700;color:#7d776a;padding:9px 6px;border-radius:999px;cursor:pointer;transition:.18s}
  .seg button.on{background:#fff;color:var(--ink);box-shadow:0 2px 8px -3px rgba(0,0,0,.25)}

  .faces{display:flex;gap:8px;margin-top:14px}
  .face{flex:1;aspect-ratio:1;border-radius:14px;background:var(--card);border:1.5px solid var(--line);
    font-size:22px;cursor:pointer;display:grid;place-items:center;transition:.15s}
  .face.on{background:#fff;border-color:var(--ink);transform:scale(1.08)}

  .actions{display:flex;gap:10px;margin-top:14px}
  .actions .btn{flex:1;padding:15px 10px;font-size:15px}

  .sig{display:flex;align-items:center;justify-content:center;gap:7px;margin:26px 0 2px}
  .sigText{
    font-family:"Segoe Script","Bradley Hand","Snell Roundhand","Brush Script MT","Lucida Handwriting",cursive;
    font-size:19px;color:#5f5a52;letter-spacing:.3px;
    transform:rotate(-4deg);display:inline-block;
    text-shadow:.7px .7px 0 rgba(95,90,82,.22), 1.3px 1.4px 0 rgba(95,90,82,.10);
  }

  .note{margin-top:16px;text-align:center;font-size:11.5px;color:#a09a8d;line-height:1.8}
  .toast{
    position:fixed;bottom:24px;right:50%;transform:translate(50%,20px);
    background:var(--ink);color:#fff;padding:11px 18px;border-radius:999px;font-size:13.5px;
    opacity:0;pointer-events:none;transition:.25s;z-index:99;white-space:nowrap;max-width:90vw
  }
  .toast.on{opacity:1;transform:translate(50%,0)}
</style>
</head>
<body>

<!-- ════════ الرئيسية ════════ -->
<section id="s-home" class="screen active">
  <div class="wrap" style="justify-content:center;display:flex;flex-direction:column;flex:1">
    <div class="mark"><i></i><i></i></div>
    <h1>نِصْف</h1>
    <p class="lead">اثنان، ورقة واحدة.<br>ارسم نصفك… وشوف نصفه بعد ما ينتهي الوقت.</p>

    <div class="steps">
      <div class="step"><b>١</b><span>نجيب لك شريكًا عشوائيًا من مكان آخر في العالم</span></div>
      <div class="step"><b>٢</b><span>ترسم نصفك في ٥٠ ثانية — بدون ما تشوف نصه</span></div>
      <div class="step"><b>٣</b><span>تلتقي الورقتان… وتنزّل الرسمة كاملة</span></div>
    </div>

    <div class="live"><span class="dot"></span> <span id="liveCount">٢٣</span> شخصًا يرسمون الآن</div>
    <button class="btn accent block" id="go">ابدأ الرسم مع شريك عشوائي</button>
    <footer class="sig">
      <span class="sigText">@miloveitti</span>
    </footer>
  </div>
</section>

<!-- ════════ البحث ════════ -->
<section id="s-search" class="screen">
  <div class="wrap" style="display:flex;flex-direction:column;flex:1">
    <div class="finder">
      <div class="rings"><span></span><span></span><span></span><b>✎</b></div>
      <div class="match">
        <b id="searchTxt">جاري البحث عن شريك…</b>
        <span id="searchSub">ثانية <span id="cd">15</span> · ابحث مع آلاف يرسمون الآن</span>
      </div>
      <button class="btn ghost" id="cancel">إلغاء</button>
    </div>
  </div>
</section>

<!-- ════════ الرسم ════════ -->
<section id="s-draw" class="screen">
  <div class="wrap" style="flex:1">
    <div class="topbar">
      <div class="timer" id="timer">1:30</div>
      <button class="btn" id="done" style="padding:11px 20px;font-size:14px">تم ✓</button>
      <div class="who">ترسم نصفك فقط<br><span id="partnerWho">الشريك: —</span></div>
    </div>

    <div class="pbar"><i id="pfill"></i></div>

    <div class="sheet">
      <canvas id="board" width="1200" height="1200"></canvas>
      <div class="veil" id="veil">
        <div class="lock">🔒</div>
        <div class="vt">نصف شريكك مخفي<br>حتى ينتهي الوقت</div>
      </div>
    </div>

    <div class="toolbar" id="bar">
      <div class="sw on" data-c="#17171e" style="background:#17171e"></div>
      <div class="sw" data-c="#ff5a52" style="background:#ff5a52"></div>
      <div class="sw" data-c="#f76808" style="background:#f76808"></div>
      <div class="sw" data-c="#f5c518" style="background:#f5c518"></div>
      <div class="sw" data-c="#30a46c" style="background:#30a46c"></div>
      <div class="sw" data-c="#2b6cee" style="background:#2b6cee"></div>
      <div class="sw" data-c="#7c5cff" style="background:#7c5cff"></div>
      <div class="sep"></div>
      <div class="sz on" data-s="10"><i style="width:7px;height:7px"></i></div>
      <div class="sz" data-s="22"><i style="width:13px;height:13px"></i></div>
      <div class="sz" data-s="40"><i style="width:19px;height:19px"></i></div>
      <button class="ib" id="fill" title="تعبئة لون">
        <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round">
          <path d="M4.5 12.5l6.8-6.8 7.6 7.6-6.8 6.8a2 2 0 0 1-2.8 0l-4.8-4.8a2 2 0 0 1 0-2.8z"/>
          <path d="M13.5 4.2l2.6 2.6"/>
          <path d="M19.4 14.6s1.9 2.4 1.9 3.8a1.9 1.9 0 1 1-3.8 0c0-1.4 1.9-3.8 1.9-3.8z"/>
        </svg>
      </button>
      <button class="ib" id="eraser" title="ممحاة">◌</button>
      <button class="ib" id="undo" title="تراجع">↺</button>
    </div>
    <p class="note">ارسم بحرية — بلا موضوع إجباري.<br>خلّ رسمك يتجه <b style="color:var(--ink)">يمين الورقة</b> عشان يتقابل مع نصيبه عند الكشف.</p>
  </div>
</section>

<!-- ════════ الكشف ════════ -->
<section id="s-reveal" class="screen">
  <div class="wrap" style="flex:1">
    <div class="revealHead">
      <h2>الورقة اكتملت ✨</h2>
      <p>نصفان من مكانين مختلفين… صاروا عملًا واحدًا</p>
    </div>

    <div class="pair" id="pair">
      <canvas class="L" id="halfL" width="600" height="1200"></canvas>
      <canvas class="R" id="halfR" width="600" height="1200"></canvas>
      <div class="contest"></div>
    </div>

    <div class="meta">
      <span id="flagB">🌍 شريكك</span>
      <span id="stamp">نِصْف · 2026</span>
      <span id="flagA">🇸🇦 أنت</span>
    </div>

    <div class="seg" id="segFlip">
      <button class="on" data-m="1">متقابلين ↔</button>
      <button data-m="0">كما هي</button>
    </div>

    <p class="tiny" style="margin:16px 0 8px;text-align:right;color:#8d8d99">كيف كانت التجربة؟</p>
    <div class="faces" id="faces">
      <div class="face" data-f="😂">😂</div>
      <div class="face" data-f="😮">😮</div>
      <div class="face" data-f="❤️">❤️</div>
      <div class="face" data-f="🔥">🔥</div>
      <div class="face" data-f="🤝">🤝</div>
    </div>

    <div class="actions">
      <button class="btn accent" id="dl">نزّل الرسمة</button>
      <button class="btn ghost" id="again">شريك جديد</button>
    </div>
    <p class="note">في النسخة الحقيقية: زر مشاركة مباشر + الرسمة تنزل بجودة عالية مع علمين وتاريخ.</p>
  </div>
</section>

<div class="toast" id="toast"></div>

<script>
(function(){
  "use strict";

  /* ══════ أدوات ══════ */
  var $ = function(s){ return document.querySelector(s); };
  var show = function(id){
    var all = document.querySelectorAll('.screen');
    for(var i=0;i<all.length;i++) all[i].classList.remove('active');
    $(id).classList.add('active');
    window.scrollTo(0,0);
  };
  var toastT;
  function toast(msg){
    var t = $('#toast'); t.textContent = msg; t.classList.add('on');
    clearTimeout(toastT); toastT = setTimeout(function(){ t.classList.remove('on'); }, 2200);
  }

  /* ══════ اللوحة — محرك رسم سلس ══════ */
  var board = $('#board'), ctx = board.getContext('2d');
  var W = board.width, H = board.height;      // 1200×1200 → النصف = 600
  var HALF = W/2;

  var color = '#17171e', size = 10, erasing = false, drawing = false;
  var strokes = [];                            // تاريخ متجهي: [{c,w,e,pts:[[x,y]…]}]
  var cur = null, prev = null, prevMid = null, lastFillAt = 0;
  var rect = null;                             // مُقاس محفوظ (لا نقيس كل حركة)

  ctx.fillStyle = '#ffffff'; ctx.fillRect(0,0,W,H);
  ctx.lineCap = 'round'; ctx.lineJoin = 'round';

  function cacheRect(){ rect = board.getBoundingClientRect(); }
  window.addEventListener('resize', function(){ rect = null; });
  window.addEventListener('orientationchange', function(){ setTimeout(function(){ rect = null; }, 300); });

  function toPoint(cx, cy){
    if(!rect) cacheRect();
    if(!rect || !rect.width) return {x:HALF+1, y:H/2};
    var x = (cx - rect.left) * (W / rect.width);
    var y = (cy - rect.top)  * (H / rect.height);
    if(x > HALF - 1.5) x = HALF - 1.5;         // مقيد على النصف الأيسر (نصفك)
    if(x < 1.5) x = 1.5;
    if(y < 1.5) y = 1.5;
    if(y > H - 1.5) y = H - 1.5;
    return {x:x, y:y};
  }
  function hexToRgb(hex){
    var v = hex.replace('#','');
    return { r: parseInt(v.substr(0,2),16), g: parseInt(v.substr(2,2),16), b: parseInt(v.substr(4,2),16) };
  }
  function floodFill(x0, y0, hex){
    var rx = 0, rw = HALF, rh = H;
    var img = ctx.getImageData(rx, 0, rw, rh);
    var d = img.data, c = hexToRgb(hex);
    var lx = Math.round(x0) - rx, ly = Math.round(y0);
    if(lx < 0) lx = 0; if(lx > rw-1) lx = rw-1;
    if(ly < 0) ly = 0; if(ly > rh-1) ly = rh-1;

    var si = (ly*rw + lx) * 4;
    var sr = d[si], sg = d[si+1], sb = d[si+2], sa = d[si+3];
    if(sr === c.r && sg === c.g && sb === c.b) return false;   // نفس اللون

    var tol = 42*42;
    var seen = new Uint8Array(rw*rh);
    var stack = [ly*rw + lx];

    while(stack.length){
      var idx = stack.pop();
      if(seen[idx]) continue;
      seen[idx] = 1;
      var i4 = idx*4;
      var dr = d[i4]-sr, dg = d[i4+1]-sg, db = d[i4+2]-sb, da = d[i4+3]-sa;
      if(dr*dr + dg*dg + db*db + da*da > tol) continue;
      d[i4] = c.r; d[i4+1] = c.g; d[i4+2] = c.b; d[i4+3] = 255;
      var x = idx % rw, y = (idx - x) / rw;
      if(x > 0)      stack.push(idx-1);
      if(x < rw-1)   stack.push(idx+1);
      if(y > 0)      stack.push(idx-rw);
      if(y < rh-1)   stack.push(idx+rw);
    }
    ctx.putImageData(img, rx, 0);
    return true;
  }

  function applyStyle(s){
    ctx.globalCompositeOperation = s.e ? 'destination-out' : 'source-over';
    ctx.strokeStyle = s.c; ctx.fillStyle = s.c;
    ctx.lineWidth = s.e ? s.w * 2.2 : s.w;
  }
  function midOf(a,b){ return {x:(a.x+b.x)/2, y:(a.y+b.y)/2}; }

  function beginStroke(p){
    cur = {c:color, w:size, e:erasing, pts:[[p.x,p.y]]};
    strokes.push(cur);
    applyStyle(cur);
    var r = (cur.e ? cur.w*2.2 : cur.w) / 2;
    ctx.beginPath(); ctx.arc(p.x, p.y, r, 0, Math.PI*2); ctx.fill();
    prev = p; prevMid = p;
  }
  function extendStroke(p){
    if(!cur) return;
    var m = midOf(prev, p);
    ctx.beginPath();
    ctx.moveTo(prevMid.x, prevMid.y);
    ctx.quadraticCurveTo(prev.x, prev.y, m.x, m.y);
    ctx.stroke();
    prevMid = m; prev = p;
    cur.pts.push([p.x, p.y]);
  }
  function endStroke(){
    if(cur && prev && prevMid){
      ctx.beginPath(); ctx.moveTo(prevMid.x, prevMid.y); ctx.lineTo(prev.x, prev.y); ctx.stroke();
      cur.pts.push([prev.x, prev.y]);
    }
    cur = null; prev = null; prevMid = null;
    ctx.globalCompositeOperation = 'source-over';
  }
  function replay(){
    ctx.globalCompositeOperation = 'source-over';
    ctx.fillStyle = '#ffffff'; ctx.fillRect(0,0,W,H);
    for(var i=0;i<strokes.length;i++){
      var s = strokes[i];
      if(s.t === 'fill'){ floodFill(s.x, s.y, s.c); continue; }
      var pts = s.pts;
      if(!pts || !pts.length) continue;
      applyStyle(s);
      if(pts.length === 1){
        var rr = (s.e ? s.w*2.2 : s.w)/2;
        ctx.beginPath(); ctx.arc(pts[0][0], pts[0][1], rr, 0, Math.PI*2); ctx.fill();
        continue;
      }
      ctx.beginPath(); ctx.moveTo(pts[0][0], pts[0][1]);
      for(var j=1;j<pts.length-1;j++){
        var mx = (pts[j][0]+pts[j+1][0])/2, my = (pts[j][1]+pts[j+1][1])/2;
        ctx.quadraticCurveTo(pts[j][0], pts[j][1], mx, my);
      }
      ctx.lineTo(pts[pts.length-1][0], pts[pts.length-1][1]);
      ctx.stroke();
    }
    ctx.globalCompositeOperation = 'source-over';
  }

  board.addEventListener('pointerdown', function(e){
    if(!drawing) return;
    e.preventDefault();
    cacheRect();                     // قياس طازج لكل لمسة → لا تعبئة في مكان غلط
    try{ board.setPointerCapture(e.pointerId); }catch(err){}
    var p = toPoint(e.clientX, e.clientY);

    if(tool === 'fill'){
      var now = Date.now();
      if(now - lastFillAt < 200) return;      // نفس اللمسة لا تتكرر
      lastFillAt = now;
      if(floodFill(p.x, p.y, color)) strokes.push({t:'fill', x:p.x, y:p.y, c:color});
      else toast('هذي المنطقة نفس اللون');
      return;
    }
    beginStroke(p);
  }, {passive:false});

  board.addEventListener('pointermove', function(e){
    if(!drawing || !cur) return;
    e.preventDefault();
    var list;
    if(e.getCoalescedEvents){
      var c = e.getCoalescedEvents();
      list = (c && c.length) ? c : [e];
    }else{ list = [e]; }
    for(var i=0;i<list.length;i++){
      extendStroke(toPoint(list[i].clientX, list[i].clientY));
    }
  }, {passive:false});

  board.addEventListener('pointerup', endStroke);
  board.addEventListener('pointercancel', endStroke);
  board.addEventListener('pointerleave', endStroke);
  board.addEventListener('contextmenu', function(e){ e.preventDefault(); });

  /* الأدوات */
  var sws = document.querySelectorAll('.sw');
  for(var i=0;i<sws.length;i++){
    sws[i].addEventListener('click', function(){
      for(var j=0;j<sws.length;j++) sws[j].classList.remove('on');
      this.classList.add('on'); color = this.dataset.c;
      if(tool !== 'fill') setTool('pen');   // لو كنت تستخدم الدلو… يبقى الدلو شغال
    });
  }
  var szs = document.querySelectorAll('.sz');
  for(var k=0;k<szs.length;k++){
    szs[k].addEventListener('click', function(){
      for(var j=0;j<szs.length;j++) szs[j].classList.remove('on');
      this.classList.add('on'); size = +this.dataset.s;
    });
  }
  var tool = 'pen';
  function setTool(t){
    tool = t; erasing = (t === 'eraser');
    $('#eraser').classList.toggle('on', t === 'eraser');
    $('#fill').classList.toggle('on', t === 'fill');
    var sh = document.querySelector('.sheet');
    if(sh) sh.classList.toggle('fillmode', t === 'fill');
    if(t === 'fill') toast('الدلو جاهز — اختر اللون واضغط داخل الشكل');
  }
  $('#eraser').addEventListener('click', function(){ setTool(tool === 'eraser' ? 'pen' : 'eraser'); });
  $('#fill').addEventListener('click', function(){ setTool(tool === 'fill' ? 'pen' : 'fill'); });
  $('#undo').addEventListener('click', function(){
    if(!strokes.length){ toast('ما فيه شي للتراجع'); return; }
    strokes.pop(); replay();
  });

  /* ══════ شريك وهمي (محاكاة) ══════ */
  var countries = [
    {n:'السعودية', f:'🇸🇦'}, {n:'الإمارات', f:'🇦🇪'}, {n:'مصر', f:'🇪🇬'},
    {n:'المغرب', f:'🇲🇦'}, {n:'البرازيل', f:'🇧🇷'}, {n:'اليابان', f:'🇯🇵'},
    {n:'تركيا', f:'🇹🇷'}, {n:'إندونيسيا', f:'🇮🇩'}
  ];
  var palette = ['#17171e','#ff5a52','#f76808','#f5c518','#30a46c','#2b6cee','#7c5cff'];
  var partner = null;

  /* ── محرّك رسم يدوي بقلم رصاص (نصف الشريك) ── */
  var GRAPHITE = ['#2f2f34','#3d3d44','#4e4e57'];
  var CRAYON   = ['#d95f57','#dfa03c','#4079bd','#4f9e69','#8a6bcf'];

  function rr(a,b){ return a + Math.random()*(b-a); }
  function pickC(){ return GRAPHITE[Math.floor(Math.random()*GRAPHITE.length)]; }

  function densify(pts, amp){
    var out=[];
    for(var i=0;i<pts.length-1;i++){
      var a=pts[i], b=pts[i+1];
      var dx=b[0]-a[0], dy=b[1]-a[1];
      var segs=Math.max(3, Math.round(Math.sqrt(dx*dx+dy*dy)/16));
      for(var s=0;s<segs;s++){
        var t=s/segs;
        out.push([a[0]+dx*t+rr(-amp,amp), a[1]+dy*t+rr(-amp,amp)]);
      }
    }
    out.push([pts[pts.length-1][0], pts[pts.length-1][1]]);
    return out;
  }

  function sketch(g, pts, w, col, passes){
    passes = passes || 2;
    for(var p=0;p<passes;p++){
      var j = densify(pts, 1.3 + p*1.2);
      g.globalAlpha = (p===0 ? .82 : .28) * rr(.86,1);
      g.strokeStyle = col;
      g.lineWidth = w*(p===0?1:.68)*rr(.88,1.12);
      g.beginPath(); g.moveTo(j[0][0], j[0][1]);
      for(var i=1;i<j.length-1;i++){
        var mx=(j[i][0]+j[i+1][0])/2, my=(j[i][1]+j[i+1][1])/2;
        g.quadraticCurveTo(j[i][0], j[i][1], mx, my);
      }
      var L=j[j.length-1]; g.lineTo(L[0], L[1]);
      g.stroke();
    }
    g.globalAlpha = 1;
  }

  function arcPts(cx,cy,rx,ry,a0,a1){
    var pts=[], n=Math.max(22, Math.round(Math.abs(a1-a0)*7));
    for(var i=0;i<=n;i++){
      var a=a0+(a1-a0)*i/n;
      var wob = 1 + Math.sin(a*2.7)*0.014 + rr(-.017,.017);
      pts.push([cx+Math.cos(a)*rx*wob, cy+Math.sin(a)*ry*wob]);
    }
    return pts;
  }
  function ring(g,cx,cy,rx,ry,w,col){
    sketch(g, arcPts(cx,cy,rx,ry, rr(-.55,0), Math.PI*2+rr(.05,.6)), w, col, 2);
  }
  function hatch(g,x0,y0,x1,y1,step,col){
    g.save(); g.globalAlpha=.14; g.strokeStyle=col; g.lineWidth=1.3;
    for(var x=x0;x<x1;x+=step){
      g.beginPath();
      g.moveTo(x+rr(-3,3), y0+rr(-4,4));
      g.lineTo(x+rr(-9,3), y1+rr(-4,4));
      g.stroke();
    }
    g.restore();
  }

  function drawFace(g,col,acc){
    var cx=300, cy=600, rx=182, ry=214;
    ring(g,cx,cy,rx,ry,5.2,col);
    g.globalAlpha=.85; g.fillStyle=col;
    g.beginPath(); g.arc(cx-64,cy-46,12,0,7); g.fill();
    g.beginPath(); g.arc(cx+64,cy-46,12,0,7); g.fill();
    g.globalAlpha=1;
    sketch(g,[[cx-80,cy+56],[cx-34,cy+108],[cx+26,cy+110],[cx+78,cy+56]],4.8,col,2);
    for(var i=0;i<5;i++){
      var bx=cx-92+i*46;
      sketch(g,[[bx,cy-ry+14],[bx+rr(-18,18),cy-ry-46]],3.6,col,1);
    }
    hatch(g,cx+62,cy+24,cx+138,cy+104,8,acc);
  }

  function drawHouse(g,col,acc){
    var x0=118,y0=590,w=364,h=300;
    sketch(g,[[x0,y0],[x0+w,y0],[x0+w,y0+h],[x0,y0+h],[x0,y0]],4.8,col,2);
    sketch(g,[[x0-22,y0],[x0+w/2,y0-168],[x0+w+20,y0]],4.8,col,2);
    sketch(g,[[x0+138,y0+h],[x0+138,y0+h-132],[x0+222,y0+h-132],[x0+222,y0+h]],4,col,1);
    sketch(g,[[x0+42,y0+64],[x0+118,y0+64],[x0+118,y0+142],[x0+42,y0+142],[x0+42,y0+64]],3.4,col,1);
    sketch(g,[[x0+80,y0+64],[x0+80,y0+142]],2.4,col,1);
    sketch(g,[[x0+42,y0+103],[x0+118,y0+103]],2.4,col,1);
    sketch(g,[[x0+w-82,y0-104],[x0+w-82,y0-166],[x0+w-36,y0-166],[x0+w-36,y0-78]],3.6,col,1);
    ring(g,478,332,52,52,3.8,acc);
    for(var i=0;i<8;i++){
      var a=i*Math.PI/4 + rr(-.06,.06);
      sketch(g,[[478+Math.cos(a)*66, 332+Math.sin(a)*66],[478+Math.cos(a)*rr(92,108), 332+Math.sin(a)*rr(92,108)]],2.6,acc,1);
    }
    sketch(g,[[60,y0+h+34],[x0-30,y0+h+30]],2.6,col,1);
    sketch(g,[[x0+w+26,y0+h+32],[552,y0+h+26]],2.6,col,1);
  }

  function drawCat(g,col,acc){
    var cx=300, cy=620, rx=162, ry=150;
    ring(g,cx,cy,rx,ry,4.8,col);
    sketch(g,[[cx-126,cy-104],[cx-102,cy-224],[cx-30,cy-142]],4.2,col,1);
    sketch(g,[[cx+126,cy-104],[cx+102,cy-224],[cx+30,cy-142]],4.2,col,1);
    ring(g,cx-60,cy-26,21,26,3.2,col);
    ring(g,cx+60,cy-26,21,26,3.2,col);
    g.globalAlpha=.85; g.fillStyle=col;
    g.beginPath(); g.arc(cx-60,cy-24,7.5,0,7); g.fill();
    g.beginPath(); g.arc(cx+60,cy-24,7.5,0,7); g.fill(); g.globalAlpha=1;
    sketch(g,[[cx-12,cy+30],[cx+12,cy+30],[cx,cy+46],[cx-12,cy+30]],2.4,acc,1);
    sketch(g,[[cx,cy+46],[cx-17,cy+64]],2.2,col,1);
    sketch(g,[[cx,cy+46],[cx+17,cy+64]],2.2,col,1);
    for(var i=-1;i<=1;i++){
      sketch(g,[[cx-50,cy+38],[cx-162,cy+20+i*24]],1.9,col,1);
      sketch(g,[[cx+50,cy+38],[cx+162,cy+20+i*24]],1.9,col,1);
    }
    hatch(g,cx+58,cy+70,cx+130,cy+138,9,acc);
  }

  function drawTree(g,col,acc){
    var cx=300;
    sketch(g,[[cx-27,936],[cx-15,706]],4.6,col,2);
    sketch(g,[[cx+27,936],[cx+15,706]],4.6,col,2);
    sketch(g,[[cx-23,954],[cx+25,954]],3.4,col,1);
    sketch(g,[[cx-11,790],[cx-76,726]],3,col,1);
    sketch(g,[[cx+11,812],[cx+78,740]],3,col,1);

    var blobs = [[0,-30,152],[-98,16,112],[98,16,112],[-58,-98,96],[58,-98,96],[0,-150,84]];
    for(var i=0;i<blobs.length;i++){
      var bx = cx+blobs[i][0], by = 560+blobs[i][1], r = blobs[i][2];
      ring(g,bx,by,r,r*0.9,3.1,col);
      hatch(g, bx-r*0.62, by-r*0.42, bx+r*0.62, by+r*0.5, 12, col);
    }
  }

  function drawHeart(g,col,acc){
    var cx=300, cy=616;
    var pts = [
      [cx, cy+152], [cx-168, cy+14], [cx-132, cy-102], [cx-62, cy-138],
      [cx, cy-74],  [cx+62, cy-138], [cx+132, cy-102], [cx+168, cy+14],
      [cx, cy+152]
    ];
    sketch(g, pts, 4.4, col, 2);
    hatch(g, cx-72, cy-26, cx+72, cy+72, 9, acc);
  }

  function makePartner(){
    var c = countries[Math.floor(Math.random()*countries.length)];
    var off = document.createElement('canvas'); off.width = HALF; off.height = H;
    var g = off.getContext('2d');
    g.fillStyle = '#fff'; g.fillRect(0,0,HALF,H);
    g.lineCap = 'round'; g.lineJoin = 'round';

    var col = pickC();
    var acc = CRAYON[Math.floor(Math.random()*CRAYON.length)];
    var subjects = [drawFace, drawHouse, drawCat, drawTree, drawHeart];
    var fn = subjects[Math.floor(Math.random()*subjects.length)];

    // إمالة بسيطة كأن الورقة مائلة
    g.save();
    g.translate(HALF/2, H/2);
    g.rotate(rr(-0.035, 0.035));
    g.translate(-HALF/2 + rr(-14,14), -H/2 + rr(-20,20));
    fn(g, col, acc);
    g.restore();

    return {country:c, canvas:off};
  }

  /* ══════ المؤقت ══════ */
  var TOTAL = 50, left = 0, tick = null, searchTimer = null;

  function fmt(s){
    var m = Math.floor(s/60), r = s%60;
    return m + ':' + (r<10?'0':'') + r;
  }
  function startCountdown(){
    left = TOTAL;
    $('#timer').textContent = fmt(left);
    $('#timer').classList.remove('warn');
    var pf0 = $('#pfill'); if(pf0){ pf0.style.width = '100%'; pf0.classList.remove('warn'); }
    clearInterval(tick);
    tick = setInterval(function(){
      left--;
      $('#timer').textContent = fmt(Math.max(left,0));
      var pf = $('#pfill');
      if(pf){
        pf.style.width = Math.max(0, (left/TOTAL)*100) + '%';
        if(left <= 15) pf.classList.add('warn'); else pf.classList.remove('warn');
      }
      if(left <= 15) $('#timer').classList.add('warn');
      if(left <= 0){ clearInterval(tick); finish(); }
    }, 1000);
  }

  /* ══════ الشبكة: ربط حقيقي بين شخصين ══════ */
  var searchWS = null, roomWS = null, netMode = false, partnerImg = null;

  function flagOf(cc){
    try{
      if(!cc || cc.length !== 2 || cc === 'XX') return '🌍';
      return String.fromCodePoint.apply(null, cc.toUpperCase().split('').map(function(c){
        return 0x1F1E6 + c.charCodeAt(0) - 65;
      }));
    }catch(e){ return '🌍'; }
  }
  function wsBase(){ return (location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host; }
  function closeAll(){
    try{ if(searchWS) searchWS.close(); }catch(e){}
    try{ if(roomWS) roomWS.close(); }catch(e){}
    searchWS = null; roomWS = null;
  }

  function startSearch(){
    show('#s-search');
    partner = null; partnerImg = null; netMode = false;
    closeAll();

    var c = 15;
    $('#searchTxt').textContent = 'جاري البحث عن شريك…';
    $('#searchSub').innerHTML = 'ثانية <span id="cd">15</span> · نبحث عن شخص حقيقي';

    var settled = false;

    function localFallback(){
      if(settled) return;
      settled = true;
      clearInterval(searchTimer);
      try{ if(searchWS) searchWS.close(); }catch(e){}
      found(true);
    }
    function realMatch(m){
      if(settled) return;
      settled = true;
      clearInterval(searchTimer);
      netMode = true;
      try{ if(searchWS) searchWS.close(); }catch(e){}
      partner = { country: { n: '', f: flagOf(m.cc) }, canvas: null };
      $('#searchTxt').textContent = 'لقينا لك شريكًا ' + flagOf(m.cc);
      $('#searchSub').textContent = 'شخص حقيقي · ورقة واحدة · استعد…';
      openRoom(m.room);
      setTimeout(beginDraw, 900);
    }

    if(location.protocol !== 'file:'){
      try{
        searchWS = new WebSocket(wsBase() + '/ws?mode=queue');
        searchWS.onmessage = function(ev){
          var m; try{ m = JSON.parse(ev.data); }catch(err){ return; }
          if(m.t === 'go') realMatch(m);
        };
        searchWS.onerror = function(){ localFallback(); };
      }catch(e){}
    }

    clearInterval(searchTimer);
    searchTimer = setInterval(function(){
      c--;
      var el = $('#cd'); if(el) el.textContent = Math.max(c,0);
      if(c <= 0) localFallback();
    }, 1000);
  }

  function openRoom(room){
    try{
      roomWS = new WebSocket(wsBase() + '/ws?room=' + encodeURIComponent(room));
      roomWS.onmessage = function(ev){
        var m; try{ m = JSON.parse(ev.data); }catch(e){ return; }
        if((m.t === 'reveal' || m.t === 'timeup') && m.theirs) loadPartnerHalf(m.theirs);
        if(m.t === 'face' && m.f) toast('تفاعل شريكك ' + m.f);
      };
    }catch(e){}
  }

  function loadPartnerHalf(dataUrl){
    var img = new Image();
    img.onload = function(){
      partnerImg = img;
      paintHalves();
      toast('وصل نصف شريكك ✓');
    };
    img.src = dataUrl;
  }

  function sendHalf(){
    if(!netMode || !roomWS || roomWS.readyState !== 1) return;
    try{
      var tmp = document.createElement('canvas');
      tmp.width = 600; tmp.height = 1200;
      var tc = tmp.getContext('2d');
      tc.fillStyle = '#fff'; tc.fillRect(0,0,600,1200);
      tc.drawImage(board, 0, 0, HALF, H, 0, 0, 600, 1200);
      var data = tmp.toDataURL('image/webp', 0.72);
      if(data.indexOf('data:image/webp') !== 0) data = tmp.toDataURL('image/jpeg', 0.78);
      roomWS.send(JSON.stringify({ t:'half', img: data }));
    }catch(e){}
  }

  $('#go').addEventListener('click', startSearch);

  function found(){
    clearInterval(searchTimer);
    partner = makePartner();
    $('#searchTxt').textContent = 'لقينا لك شريكًا ' + partner.country.f;
    $('#searchSub').textContent = 'ورقة واحدة، نصفان. استعد…';
    setTimeout(beginDraw, 1100);
  }
  $('#cancel').addEventListener('click', function(){
    clearInterval(searchTimer); closeAll(); show('#s-home');
  });

  function beginDraw(){
    strokes = []; cur = null; prev = null; prevMid = null;
    replay(); setTool('pen');
    var nm = (partner && partner.country && partner.country.n) ? partner.country.n + ' ' : '';
    var fl = partner ? partner.country.f : '🌍';
    $('#partnerWho').textContent = 'الشريك: ' + nm + fl;
    $('#veil').style.display = 'flex';
    show('#s-draw');
    drawing = true;
    rect = null; setTimeout(cacheRect, 30);
    startCountdown();
  }

  $('#done').addEventListener('click', function(){ clearInterval(tick); finish(); });

  /* ══════ الكشف ══════ */
  var mirror = true;                      // الوضع الافتراضي: النصفان متقابلان

  function paintHalves(){
    var hl = $('#halfL'), hr = $('#halfR');     // hl = أنت (يسار) · hr = الشريك (يمين)
    var gl = hl.getContext('2d'), gr = hr.getContext('2d');

    // نصفك — كما رسمته
    gl.setTransform(1,0,0,1,0,0);
    gl.fillStyle = '#fff'; gl.fillRect(0,0,600,1200);
    gl.drawImage(board, 0, 0, HALF, H, 0, 0, 600, 1200);

    // نصف شريكك — على اليمين
    gr.setTransform(1,0,0,1,0,0);
    gr.fillStyle = '#fff'; gr.fillRect(0,0,600,1200);
    var src = partnerImg || (partner && partner.canvas);
    if(src){
      if(mirror) gr.setTransform(-1,0,0,1,600,0);   // انعكاس مرآة → يتقابلان عند الوسط
      gr.drawImage(src, 0, 0, 600, 1200);
      gr.setTransform(1,0,0,1,0,0);
    }
  }

  var segBtns = document.querySelectorAll('#segFlip button');
  for(var s2=0;s2<segBtns.length;s2++){
    segBtns[s2].addEventListener('click', function(){
      for(var j=0;j<segBtns.length;j++) segBtns[j].classList.remove('on');
      this.classList.add('on');
      mirror = this.dataset.m === '1';
      paintHalves();
    });
  }

  function finish(){
    drawing = false;
    clearInterval(tick);

    sendHalf();
    paintHalves();

    $('#flagA').textContent = '🌍 أنت';
    $('#flagB').textContent = partner ? (partner.country.f + ' ' + (partner.country.n || 'شريكك')) : '🌍 شريكك';

    show('#s-reveal');
    var pair = $('#pair');
    pair.classList.remove('in');
    requestAnimationFrame(function(){
      requestAnimationFrame(function(){ pair.classList.add('in'); });
    });

    var fs = document.querySelectorAll('.face');
    for(var i=0;i<fs.length;i++) fs[i].classList.remove('on');
  }

  var faces = document.querySelectorAll('.face');
  for(var f=0;f<faces.length;f++){
    faces[f].addEventListener('click', function(){
      for(var j=0;j<faces.length;j++) faces[j].classList.remove('on');
      this.classList.add('on');
      if(netMode && roomWS && roomWS.readyState === 1){
        try{ roomWS.send(JSON.stringify({ t:'face', f:this.dataset.f })); }catch(e){}
      }
      toast('وصلت للطرف الثاني ' + this.dataset.f);
    });
  }

  /* التنزيل */
  $('#dl').addEventListener('click', function(){
    var out = document.createElement('canvas');
    out.width = 1200; out.height = 1340;
    var o = out.getContext('2d');
    o.fillStyle = '#fff'; o.fillRect(0,0,1200,1340);

    o.drawImage($('#halfL'), 0, 0, 600, 1200);
    o.drawImage($('#halfR'), 600, 0, 600, 1200);

    o.fillStyle = '#17171e'; o.fillRect(0,1200,1200,140);
    o.fillStyle = '#ffffff';
    o.font = '600 34px "Segoe UI",system-ui,sans-serif';
    o.textAlign = 'center';
    o.fillText('نِصْف  ·  اثنان، ورقة واحدة', 600, 1258);
    o.font = '400 24px "Segoe UI",system-ui,sans-serif';
    o.fillStyle = 'rgba(255,255,255,.72)';
    var d = new Date();
    o.fillText(partner.country.f + ' × 🇸🇦   ·   ' + d.getFullYear(), 600, 1300);

    try{
      var a = document.createElement('a');
      a.download = 'nisf-' + Date.now() + '.png';
      a.href = out.toDataURL('image/png');
      a.click();
      toast('نزلت الرسمة ✓');
    }catch(err){
      toast('التنزيل يحتاج تفتح الملف بمتصفح مستقل');
    }
  });

  $('#again').addEventListener('click', function(){ closeAll(); netMode = false; partnerImg = null; show('#s-home'); });

})();
</script>
</body>
</html>
`;
