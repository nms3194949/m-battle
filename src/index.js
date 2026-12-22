// M Battle — Cloudflare Worker
// - 靜態網頁：public/（assets）
// - /ws/<房號>：對戰房間（Room Durable Object，WebSocket Hibernation）
// - /api/*：錄影紀錄庫、額度計數、管理後台（Archive Durable Object，SQLite）
import { DurableObject } from "cloudflare:workers";

const ROOM_RE = /^[a-z0-9][a-z0-9_.-]{0,47}$/;
const TOPIC_RE = /^[a-z][a-z0-9_.-]{0,47}$/;
const MAX_PLAYERS = 6;        // 對戰房上限
const MAX_LOBBY = 200;        // 配對大廳（mm- 開頭）上限
const MAX_MSG = 8192;
const MAX_PRESENCE = 1800;

const json = (obj, status = 200) => new Response(JSON.stringify(obj), { status, headers: { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" } });
const archive = (env) => env.ARCHIVE.get(env.ARCHIVE.idFromName("main"));

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const ip = request.headers.get("cf-connecting-ip") || "0.0.0.0";

    if (url.pathname.startsWith("/ws/")) {
      let name = "";
      try { name = decodeURIComponent(url.pathname.slice(4)); } catch (_) {}
      if (!ROOM_RE.test(name)) return new Response("bad room", { status: 400 });
      if (request.headers.get("Upgrade") !== "websocket") return new Response("expected websocket", { status: 426 });
      // 額度閘門：關閉線上或超過今日上限就拒絕
      const gate = await archive(env).fetch("https://a/gate", { method: "POST", body: JSON.stringify({ lobby: name.startsWith("mm-") }) });
      if (gate.status !== 200) return new Response("online closed", { status: 503 });
      const stub = env.ROOMS.get(env.ROOMS.idFromName(name));
      const fwd = new Request(request);
      fwd.headers.set("x-room", name);
      return stub.fetch(fwd);
    }

    if (url.pathname.startsWith("/api/")) {
      const fwd = new Request("https://a" + url.pathname + url.search, { method: request.method, headers: { "x-ip": ip, "x-admin": request.headers.get("x-admin") || "", "content-type": "application/json" }, body: request.method === "GET" ? undefined : await request.text() });
      return archive(env).fetch(fwd);
    }

    if (url.pathname === "/health") return new Response("ok");
    return env.ASSETS.fetch(request);
  },
};

/* ======================= 對戰房間 ======================= */
const HOLD_MS = 15000;        // 斷線後保留座位多久，等玩家重連
const MAX_MISSED = 60;        // 斷線期間最多幫他留幾則訊息（攻擊等）

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    this.held = {};           // 斷線保留中：{ id: { presence, until } }
    this.missed = new Map();  // 斷線期間錯過的訊息（只放記憶體）
    this.ctx.blockConcurrencyWhile(async () => {
      this.held = (await this.ctx.storage.get("held")) || {};
      this.sec = (await this.ctx.storage.get("sec")) || "";
    });
  }

  // 重連憑證：只有原本的玩家知道，別人拿到玩家代號也不能冒用
  async keyOf(id) {
    if (!this.sec) { this.sec = crypto.randomUUID() + crypto.randomUUID(); await this.ctx.storage.put("sec", this.sec); }
    const k = await crypto.subtle.importKey("raw", new TextEncoder().encode(this.sec), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
    const b = new Uint8Array(await crypto.subtle.sign("HMAC", k, new TextEncoder().encode(id)));
    return [...b].slice(0, 16).map((x) => x.toString(16).padStart(2, "0")).join("");
  }

  live() { return this.ctx.getWebSockets().filter((w) => w.readyState === 1 && (w.deserializeAttachment() || {}).id); }

  async fetch(request) {
    const name = request.headers.get("x-room") || "", lobby = name.startsWith("mm-");
    const cap = lobby ? MAX_LOBBY : MAX_PLAYERS;
    const q = new URL(request.url).searchParams, wantId = q.get("id") || "", wantKey = q.get("key") || "";
    const resume = !lobby && !!this.sec && /^[0-9a-f]{16}$/.test(wantId) && wantKey === (await this.keyOf(wantId));
    const id = resume ? wantId : crypto.randomUUID().replace(/-/g, "").slice(0, 16);
    const key = lobby ? "" : await this.keyOf(id);
    // ---- 以下沒有 await，避免兩條連線同時搶同一個座位
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    const old = this.live().filter((w) => w.deserializeAttachment().id === id);
    const others = this.live().length - old.length + Object.keys(this.held).filter((h) => h !== id).length;
    this.ctx.acceptWebSocket(server);
    if (others >= cap) {
      server.send(JSON.stringify({ t: "full" }));
      server.close(4001, "room full");
      return new Response(null, { status: 101, webSocket: client });
    }
    const h = this.held[id], kept = !!(h || old.length);
    const presence = h ? h.presence : old.length ? old[0].deserializeAttachment().presence || {} : {};
    for (const w of old) { w.serializeAttachment({}); try { w.close(4002, "replaced"); } catch (_) {} }   // 換網路時舊連線可能還沒斷，直接取代
    server.serializeAttachment({ id, presence, lobby });
    server.send(JSON.stringify({ t: "hello", peer: id, key, kept, peers: this.list(id) }));
    for (const s of this.missed.get(id) || []) server.send(s);
    this.missed.delete(id);
    if (h) { delete this.held[id]; await this.ctx.storage.put("held", this.held); }
    this.broadcast({ t: "join", peer: id, presence }, server);
    return new Response(null, { status: 101, webSocket: client });
  }

  list(exceptId) {
    const out = [];
    for (const w of this.live()) {
      const a = w.deserializeAttachment();
      if (a.id !== exceptId) out.push({ peer: a.id, presence: a.presence || {} });
    }
    for (const [id, h] of Object.entries(this.held)) if (id !== exceptId) out.push({ peer: id, presence: h.presence, away: true });
    return out;
  }

  broadcast(obj, except) {
    const s = JSON.stringify(obj);
    for (const w of this.ctx.getWebSockets()) {
      if (w === except) continue;
      try { w.send(s); } catch (_) {}
    }
    if (obj.t === "msg" && obj.topic !== "ai") for (const id of Object.keys(this.held)) {
      const L = this.missed.get(id) || [];
      if (L.length < MAX_MISSED) { L.push(s); this.missed.set(id, L); }
    }
  }

  async webSocketMessage(ws, msg) {
    if (typeof msg !== "string" || msg.length > MAX_MSG) return;
    let m;
    try { m = JSON.parse(msg); } catch (_) { return; }
    const a = ws.deserializeAttachment();
    if (!a || !a.id || !m || typeof m !== "object") return;
    if (m.t === "pres" && m.p && typeof m.p === "object" && !Array.isArray(m.p)) {
      const next = { ...a.presence };
      for (const [k, v] of Object.entries(m.p)) {
        if (!/^[A-Za-z_][A-Za-z0-9_-]{0,31}$/.test(k)) continue;
        if (v === null) delete next[k]; else next[k] = v;
      }
      if (JSON.stringify(next).length > MAX_PRESENCE) return;
      a.presence = next;
      ws.serializeAttachment(a);
      this.broadcast({ t: "pres", peer: a.id, presence: next });
    } else if (m.t === "emit" && typeof m.topic === "string" && TOPIC_RE.test(m.topic)) {
      this.broadcast({ t: "msg", peer: a.id, topic: m.topic, data: m.data ?? null });
    }
  }

  // 正常離開（1000）立刻通知；其他都當成斷線，座位保留 15 秒
  async drop(ws, code) {
    const a = ws.deserializeAttachment();
    if (!a || !a.id) return;
    try { ws.serializeAttachment({}); } catch (_) {}
    if (code === 1000 || a.lobby) { this.broadcast({ t: "leave", peer: a.id }, ws); await this.tidy(); return; }
    this.held[a.id] = { presence: a.presence || {}, until: Date.now() + HOLD_MS };
    this.broadcast({ t: "away", peer: a.id }, ws);
    await this.ctx.storage.put("held", this.held);
    await this.ctx.storage.setAlarm(Math.min(...Object.values(this.held).map((h) => h.until)));
  }

  async webSocketClose(ws, code) {
    await this.drop(ws, code);
    try { ws.close(code === 1005 || code === 1006 ? 1000 : code, "bye"); } catch (_) {}
  }

  async webSocketError(ws) { await this.drop(ws, 1006); }

  async alarm() {
    const now = Date.now(), gone = Object.keys(this.held).filter((id) => this.held[id].until <= now);
    for (const id of gone) { delete this.held[id]; this.missed.delete(id); this.broadcast({ t: "leave", peer: id }); }
    if (gone.length) await this.ctx.storage.put("held", this.held);
    const left = Object.values(this.held).map((h) => h.until);
    if (left.length) await this.ctx.storage.setAlarm(Math.min(...left)); else await this.tidy();
  }

  // 房間空了就清掉儲存內容
  async tidy() {
    if (this.live().length || Object.keys(this.held).length) return;
    this.sec = "";
    this.missed.clear();
    await this.ctx.storage.deleteAll();
  }
}

/* ======================= 紀錄庫＋額度＋管理 ======================= */
// 預設設定（可在 /admin.html 修改）
const DEFAULTS = {
  online: true,          // 開放線上對戰（好友房、快速配對）
  recording: true,       // 接收玩家上傳的錄影
  ghosts: true,          // 單人／補位使用錄影對手
  maxPerTier: 300,       // 每個等級最多保留幾筆
  maxDays: 30,           // 超過幾天自動刪除（0＝永久保留）
  uidPerDay: 30,         // 同一玩家每天最多上傳幾筆
  ipPerDay: 80,          // 同一 IP 每天最多上傳幾筆
  maxPps: 4.5,           // 電腦：每秒放置方塊上限（超過視為外掛／AI）
  maxPpsM: 3.5,          // 手機：每秒放置方塊上限（觸控很難超過 3）
  maxApm: 160,           // 每分鐘攻擊上限（超過不收）
  connCap: 3500,         // 每天線上連線上限（約對應免費額度；0＝不限）
  warnPct: 70,           // 用量達幾 % 時通知
};
const STAR_APM = [null, [0, 12], [12, 25], [25, 45], [45, 70], [70, 1e9]]; // 與前端星級一致
const TIERS = [0, 10, 20, 30, 45, 60, 80, 100]; // 每分鐘攻擊（APM）分級門檻

const today = () => new Date().toISOString().slice(0, 10); // UTC 日期（Cloudflare 免費額度也是 UTC 重置）
const tierOf = (apm) => { let t = 0; for (let i = 0; i < TIERS.length; i++) if (apm >= TIERS[i]) t = i; return t; };
const clean = (s, n) => String(s || "").replace(/[\u0000-\u001f<>]/g, "").trim().slice(0, n);

export class Archive extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
    this.sql.exec(`CREATE TABLE IF NOT EXISTS replays(id INTEGER PRIMARY KEY AUTOINCREMENT, uid TEXT, name TEXT, tag TEXT, apm REAL, lines INTEGER, tier INTEGER, created INTEGER, ip TEXT, data TEXT)`);
    this.sql.exec(`CREATE INDEX IF NOT EXISTS rp_tier ON replays(tier, created)`);
    try { this.sql.exec(`ALTER TABLE replays ADD COLUMN plat TEXT DEFAULT ''`); } catch (_) {} // v0.8：手機 m／電腦 pc
    try { this.sql.exec(`ALTER TABLE replays ADD COLUMN pps REAL`); } catch (_) {} // v0.9：每秒放置方塊（給後台看分布）
    this.sql.exec(`CREATE TABLE IF NOT EXISTS profiles(uid TEXT PRIMARY KEY, name TEXT, tag TEXT, data TEXT, updated INTEGER)`); // 段位／星級備份（引繼碼）
    this.sql.exec(`CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT)`);
  }

  get(k, d) { const r = this.sql.exec("SELECT v FROM kv WHERE k=?", k).toArray()[0]; return r ? JSON.parse(r.v) : d; }
  put(k, v) { this.sql.exec("INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", k, JSON.stringify(v)); }
  cfg() { return { ...DEFAULTS, ...this.get("cfg", {}) }; }
  bump(name, by = 1) { const k = "c:" + today() + ":" + name; const v = this.get(k, 0) + by; this.put(k, v); return v; }
  count(name, day = today()) { return this.get("c:" + day + ":" + name, 0); }

  async notify(text) {
    const alerts = this.get("alerts", []);
    alerts.unshift({ t: Date.now(), text });
    this.put("alerts", alerts.slice(0, 50));
    if (this.env.LINE_TOKEN && this.env.LINE_TO) {
      try {
        await fetch("https://api.line.me/v2/bot/message/push", {
          method: "POST",
          headers: { "content-type": "application/json", authorization: "Bearer " + this.env.LINE_TOKEN },
          body: JSON.stringify({ to: this.env.LINE_TO, messages: [{ type: "text", text: "【M Battle】" + text }] }),
        });
      } catch (_) {}
    }
  }

  async usageCheck() {
    const c = this.cfg();
    if (!c.connCap) return;
    const used = this.count("conn"), pct = Math.round((used / c.connCap) * 100), d = today();
    if (pct >= c.warnPct && !this.get("warned:" + d, false)) { this.put("warned:" + d, true); await this.notify(`今日線上連線已達 ${pct}%（${used}/${c.connCap}）。可到管理後台調整或暫停線上。`); }
    if (used >= c.connCap && !this.get("capped:" + d, false)) { this.put("capped:" + d, true); await this.notify(`今日線上連線已滿（${used}），新的線上連線會被擋下，單人模式不受影響。台灣時間早上 8 點（UTC 0 點）自動重置。`); }
  }

  pruneOld() {
    const c = this.cfg();
    if (c.maxDays > 0) this.sql.exec("DELETE FROM replays WHERE created < ?", Date.now() - c.maxDays * 86400000);   // 0＝永久保留
    for (let t = 0; t < TIERS.length; t++) {
      for (const pl of ["m", "pc", ""]) this.sql.exec("DELETE FROM replays WHERE tier=? AND plat=? AND id NOT IN (SELECT id FROM replays WHERE tier=? AND plat=? ORDER BY created DESC LIMIT ?)", t, pl, t, pl, c.maxPerTier);
    }
  }

  async fetch(request) {
    const url = new URL(request.url), p = url.pathname, ip = request.headers.get("x-ip") || "";
    const c = this.cfg();

    // ---- 額度閘門（每條 WebSocket 連線前呼叫）
    if (p === "/gate") {
      if (!c.online) return new Response("closed", { status: 503 });
      const body = await request.json().catch(() => ({}));
      if (c.connCap && this.count("conn") >= c.connCap) { await this.usageCheck(); return new Response("cap", { status: 503 }); }
      this.bump(body.lobby ? "lobby" : "conn");
      if (!body.lobby) await this.usageCheck();
      return new Response("ok");
    }

    // ---- 公開狀態
    if (p === "/api/status") {
      const capped = c.connCap && this.count("conn") >= c.connCap;
      const online = c.online && !capped;
      return json({ online, recording: c.recording, ghosts: c.ghosts, msg: !c.online ? "線上對戰暫停中，先玩單人吧。" : capped ? "今日線上額度已滿，台灣時間早上 8 點重置；單人模式照常可玩。" : "" });
    }

    // ---- 上傳錄影
    if (p === "/api/replay" && request.method === "POST") {
      if (!c.recording) return json({ ok: false, why: "off" });
      const b = await request.json().catch(() => null);
      if (!b || typeof b.rec !== "string" || !/^[0-9a-z]{6,24}$/.test(b.uid || "")) return json({ ok: false, why: "bad" }, 400);
      if (this.get("bans", []).includes(b.uid)) return json({ ok: false, why: "ban" });
      const rec = b.rec.split(";").filter(Boolean).map((s) => s.split(",").map(Number));
      if (rec.length < 20 || rec.length > 1200 || b.rec.length > 20000) return json({ ok: false, why: "len" }, 400);
      if (!rec.every((r) => r.length === 4 && r.every(Number.isFinite) && r[1] >= 0 && r[1] <= 6 && r[2] >= 0 && r[2] <= 3 && r[3] >= -2 && r[3] <= 9)) return json({ ok: false, why: "bad" }, 400);
      for (let i = 1; i < rec.length; i++) if (rec[i][0] < rec[i - 1][0]) return json({ ok: false, why: "bad" }, 400);
      const dur = Math.max(1, rec[rec.length - 1][0]) / 1000;
      const pps = rec.length / dur, apm = (Math.max(0, Number(b.sent) || 0) / dur) * 60;
      const rej = (why, detail) => { this.bump("rej"); this.bump("rej:" + why); const L = this.get("rejlog", []); L.unshift({ t: Date.now(), uid: b.uid, name: clean(b.name, 12) || "玩家", tag: clean(b.tag, 4), plat: b.plat === "pc" ? "pc" : "m", ip, why, d: detail }); this.put("rejlog", L.slice(0, 100)); return json({ ok: false, why: why === "pps" || why === "apm" || why === "short" ? "filtered" : "rate" }); };   // 擋下原因記錄，後台可查
      const ppsLim = b.plat === "pc" ? c.maxPps : c.maxPpsM;
      if (pps > ppsLim) return rej("pps", `${b.plat === "pc" ? "電腦" : "手機"}每秒 ${pps.toFixed(2)} 塊（上限 ${ppsLim}）`);
      if (apm > c.maxApm) return rej("apm", `APM ${apm.toFixed(1)}（上限 ${c.maxApm}）`);
      if (dur < 20) return rej("short", `只打了 ${dur.toFixed(1)} 秒`);
      if (this.count("u:" + b.uid) >= c.uidPerDay) return rej("uid", `今天已上傳 ${this.count("u:" + b.uid)} 筆（上限 ${c.uidPerDay}）`);
      if (this.count("ip:" + ip) >= c.ipPerDay) return rej("ip", `這個 IP 今天已上傳 ${this.count("ip:" + ip)} 筆（上限 ${c.ipPerDay}）`);
      this.bump("u:" + b.uid); this.bump("ip:" + ip); this.bump("upl");
      this.sql.exec("INSERT INTO replays(uid,name,tag,apm,lines,tier,created,ip,data,plat,pps) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        b.uid, clean(b.name, 12) || "玩家", clean(b.tag, 4), Math.round(apm * 10) / 10, Math.max(0, b.lines | 0), tierOf(apm), Date.now(), ip, b.rec, b.plat === "pc" ? "pc" : "m", Math.round(pps * 100) / 100);
      if (this.count("upl") % 20 === 1) this.pruneOld();
      return json({ ok: true, tier: tierOf(apm) });
    }

    // ---- 取錄影對手
    if (p === "/api/ghosts") {
      if (!c.ghosts) return json({ list: [] });
      const n = Math.max(1, Math.min(5, Number(url.searchParams.get("n")) || 1));
      const apm = Math.max(0, Number(url.searchParams.get("apm")) || 20), uid = url.searchParams.get("uid") || "";
      const t = tierOf(apm), star = Math.max(0, Math.min(5, Number(url.searchParams.get("star")) | 0));
      const plat = url.searchParams.get("plat") === "pc" ? "pc" : "m"; // 手機與電腦分開配對（舊紀錄沒有標記，兩邊都可用）
      const PF = "(plat='" + plat + "' OR plat='') AND ";
      const ids = (r) => r.map((x) => x.id).join(",") || "0";
      let rows;
      if (star) {
        // 玩家指定星級：先找該星級範圍內的紀錄，不夠再找 APM 最接近的
        const [lo, hi] = STAR_APM[star];
        rows = this.sql.exec("SELECT id,name,tag,apm,plat,data FROM replays WHERE " + PF + "apm>=? AND apm<? AND uid<>? ORDER BY RANDOM() LIMIT ?", lo, hi, uid, n).toArray();
        // 不夠時用自己在該星級的紀錄補；仍不夠就由前端補同星級 AI（不跨星級，避免太難）
        if (rows.length < n) rows = rows.concat(this.sql.exec("SELECT id,name,tag,apm,plat,data FROM replays WHERE " + PF + "apm>=? AND apm<? AND id NOT IN (" + ids(rows) + ") ORDER BY RANDOM() LIMIT ?", lo, hi, n - rows.length).toArray());
      } else {
        rows = this.sql.exec("SELECT id,name,tag,apm,plat,data FROM replays WHERE " + PF + "tier BETWEEN ? AND ? AND uid<>? ORDER BY RANDOM() LIMIT ?", Math.max(0, t - 1), t + 1, uid, n).toArray();
        if (rows.length < n) rows = rows.concat(this.sql.exec("SELECT id,name,tag,apm,plat,data FROM replays WHERE " + PF + "uid<>? AND id NOT IN (" + ids(rows) + ") ORDER BY RANDOM() LIMIT ?", uid, n - rows.length).toArray());
      }
      // 別人的紀錄不夠時，用自己的紀錄補（測試初期或冷門等級）
      if (!star && rows.length < n) rows = rows.concat(this.sql.exec("SELECT id,name,tag,apm,plat,data FROM replays WHERE " + PF + "id NOT IN (" + (rows.map((r) => r.id).join(",") || "0") + ") ORDER BY RANDOM() LIMIT ?", n - rows.length).toArray());
      this.bump("ghost", rows.length);
      return json({ list: rows.map((r) => ({ id: r.id, name: r.name, tag: r.tag, apm: r.apm, plat: r.plat || "", rec: r.data })) });
    }

    // ---- 前端錯誤回報（保留最近 200 則）
    if (p === "/api/err" && request.method === "POST") {
      if (this.count("err:" + ip) >= 30) return json({ ok: false });
      this.bump("err:" + ip);
      const b = await request.json().catch(() => ({}));
      this.sql.exec("CREATE TABLE IF NOT EXISTS errs(id INTEGER PRIMARY KEY AUTOINCREMENT, t INTEGER, w TEXT, m TEXT, s TEXT, v TEXT, ua TEXT, st TEXT)");
      this.sql.exec("INSERT INTO errs(t,w,m,s,v,ua,st) VALUES(?,?,?,?,?,?,?)", Date.now(), String(b.w || "").slice(0, 30), String(b.m || "").slice(0, 200), String(b.s || "").slice(0, 600), String(b.v || "").slice(0, 20), String(b.ua || "").slice(0, 160), JSON.stringify(b.st || null).slice(0, 300));
      this.sql.exec("DELETE FROM errs WHERE id <= (SELECT MAX(id) FROM errs) - 200");
      return json({ ok: true });
    }

    // ---- 玩家資料備份（引繼碼）
    if (p === "/api/profile") {
      if (request.method === "POST") {
        if (this.count("pf:" + ip) >= 600) return json({ ok: false, why: "rate" });
        const b = await request.json().catch(() => null);
        if (!b || !/^[0-9a-z]{12}$/.test(b.uid || "")) return json({ ok: false, why: "bad" }, 400);
        this.bump("pf:" + ip);
        const old = this.sql.exec("SELECT data FROM profiles WHERE uid=?", b.uid).toArray()[0];
        const data = old ? JSON.parse(old.data || "{}") : {};
        for (const pl of ["m", "pc"]) {
          const x = b.data && b.data[pl];
          if (!x || typeof x !== "object") continue;
          const rk = x.rank && typeof x.rank === "object" ? { r: Math.max(0, Math.min(30, x.rank.r | 0)), s: Math.max(0, Math.min(5, x.rank.s | 0)) } : (data[pl] || {}).rank || null;
          data[pl] = { apm: Math.max(0, Math.min(300, Number(x.apm) || 0)), best: Math.max(0, Math.min(5, x.best | 0)), rank: rk };
        }
        this.sql.exec("INSERT INTO profiles(uid,name,tag,data,updated) VALUES(?,?,?,?,?) ON CONFLICT(uid) DO UPDATE SET name=excluded.name, tag=excluded.tag, data=excluded.data, updated=excluded.updated",
          b.uid, clean(b.name, 12) || "玩家", /^\d{4}$/.test(b.tag || "") ? b.tag : "", JSON.stringify(data), Date.now());
        return json({ ok: true });
      }
      if (this.count("pfg:" + ip) >= 40) return json({ ok: false, why: "rate" }, 429);
      this.bump("pfg:" + ip);
      const code = (url.searchParams.get("code") || "").toLowerCase();
      const r = /^[0-9a-z]{12}$/.test(code) && this.sql.exec("SELECT name,tag,data FROM profiles WHERE uid=?", code).toArray()[0];
      if (!r) return json({ ok: false });
      return json({ ok: true, name: r.name, tag: r.tag, data: JSON.parse(r.data || "{}") });
    }

    // ---- 管理後台
    if (p.startsWith("/api/admin/")) {
      if (!this.env.ADMIN_KEY || request.headers.get("x-admin") !== this.env.ADMIN_KEY) return json({ ok: false, why: "auth" }, 401);
      const a = p.slice(11);
      if (a === "stats") {
        const days = [];
        for (let i = 0; i < 7; i++) { const d = new Date(Date.now() - i * 86400000).toISOString().slice(0, 10); days.push({ d, conn: this.count("conn", d), lobby: this.count("lobby", d), upl: this.count("upl", d), rej: this.count("rej", d), ghost: this.count("ghost", d) }); }
        const tiers = this.sql.exec("SELECT tier, COUNT(*) n, SUM(plat='m') m, SUM(plat='pc') pc FROM replays GROUP BY tier").toArray();
        const total = this.sql.exec("SELECT COUNT(*) n, COALESCE(SUM(LENGTH(data)),0) bytes FROM replays").toArray()[0];
        const recent = this.sql.exec("SELECT id,uid,name,tag,apm,lines,tier,created,ip,plat FROM replays ORDER BY id DESC LIMIT 6").toArray();
        const players = this.sql.exec("SELECT COUNT(DISTINCT uid) n FROM replays").toArray()[0].n;
        const top = this.sql.exec("SELECT uid,name,tag,MAX(plat) plat,COUNT(*) n,MAX(apm) apm FROM replays GROUP BY uid ORDER BY n DESC LIMIT 15").toArray();
        let errs = []; try { errs = this.sql.exec("SELECT w,m,COUNT(*) n,MAX(t) t,s,v,ua,st FROM errs GROUP BY w,m ORDER BY t DESC LIMIT 40").toArray(); } catch (_) {}   // 同樣的錯誤合併計數
        const rejWhy = {}; for (const k of ["pps", "apm", "short", "uid", "ip"]) rejWhy[k] = [0, 1, 2, 3, 4, 5, 6].reduce((a, i) => a + this.count("rej:" + k, new Date(Date.now() - i * 86400000).toISOString().slice(0, 10)), 0);
        return json({ ok: true, rejlog: this.get("rejlog", []).slice(0, 50), rejWhy, cfg: c, days, tiers, total, recent, top: top.slice(0, 5), players, errs, tierEdges: TIERS, alerts: this.get("alerts", []), bans: this.get("bans", []).length, line: !!(this.env.LINE_TOKEN && this.env.LINE_TO) });
      }
      if (a === "dist") {   // 實際分布：手機／電腦各自的平均、前 5%、最高
        for (const r of this.sql.exec("SELECT id,data FROM replays WHERE pps IS NULL LIMIT 400").toArray()) { const rec = String(r.data || "").split(";").filter(Boolean); const dur = Math.max(1, Number((rec[rec.length - 1] || "0").split(",")[0])) / 1000; const v = Math.round(rec.length / dur * 100) / 100; this.sql.exec("UPDATE replays SET pps=? WHERE id=?", Number.isFinite(v) ? v : 0, r.id); }
        const out = {};
        for (const pl of ["pc", "m"]) {
          const n = this.sql.exec("SELECT COUNT(*) n FROM replays WHERE plat=?", pl).toArray()[0].n, o = { n };
          if (n) for (const k of ["apm", "pps"]) {
            const st = this.sql.exec(`SELECT COUNT(*) c, ROUND(AVG(${k}),2) avg, MAX(${k}) mx FROM replays WHERE plat=? AND ${k} > 0`, pl).toArray()[0];
            const p95 = this.sql.exec(`SELECT ${k} v FROM replays WHERE plat=? AND ${k} > 0 ORDER BY ${k} DESC LIMIT 1 OFFSET ?`, pl, Math.floor(st.c * 0.05)).toArray()[0];
            o[k] = { avg: st.avg, p95: p95 ? p95.v : null, max: st.mx };
          }
          out[pl] = o;
        }
        return json({ ok: true, dist: out, cfg: { maxPps: c.maxPps, maxPpsM: c.maxPpsM, maxApm: c.maxApm } });
      }
      if (a === "points") {   // 散布圖用：每筆錄影的速度與攻擊
        const rows = this.sql.exec("SELECT id,name,tag,plat,apm,pps,created FROM replays WHERE pps > 0 ORDER BY id DESC LIMIT 3000").toArray();
        return json({ ok: true, rows });
      }
      if (a === "replay") {   // 單筆錄影內容（給後台回放）
        const r = this.sql.exec("SELECT id,uid,name,tag,apm,lines,tier,created,plat,pps,data FROM replays WHERE id=?", Number(url.searchParams.get("id")) || 0).toArray()[0];
        return r ? json({ ok: true, r }) : json({ ok: false, why: "none" }, 404);
      }
      if (a === "replays") {   // 錄影庫：搜尋＋篩選＋分頁
        const q = (url.searchParams.get("q") || "").trim(), pl = url.searchParams.get("plat") || "", tr = url.searchParams.get("tier"), uid = url.searchParams.get("uid") || "";
        const page = Math.max(0, Number(url.searchParams.get("page")) || 0), per = 20;
        const [nm, tg] = q.split("#"), tag = (tg || "").replace(/m$/i, "");
        const W = "WHERE (?='' OR uid=?) AND (?='' OR name LIKE ? OR uid=?) AND (?='' OR tag=?) AND (?='' OR plat=?) AND (?='' OR tier=?)";
        const args = [uid, uid, nm || "", "%" + (nm || "") + "%", q, tag, tag, pl, pl, tr ?? "", Number(tr) || 0];
        const n = this.sql.exec("SELECT COUNT(*) n FROM replays " + W, ...args).toArray()[0].n;
        const rows = this.sql.exec("SELECT id,uid,name,tag,apm,lines,tier,created,ip,plat,pps FROM replays " + W + " ORDER BY id DESC LIMIT ? OFFSET ?", ...args, per, page * per).toArray();
        return json({ ok: true, n, per, page, rows });
      }
      if (a === "players") {   // 玩家排行：分頁＋搜尋
        const q = (url.searchParams.get("q") || "").trim(), page = Math.max(0, Number(url.searchParams.get("page")) || 0), per = 15, sort = url.searchParams.get("sort") === "last" ? "last" : url.searchParams.get("sort") === "apm" ? "apm" : "n";
        const nm = q.split("#")[0];
        const W = "WHERE (?='' OR name LIKE ? OR uid=?)", args = [nm, "%" + nm + "%", q];
        const n = this.sql.exec("SELECT COUNT(DISTINCT uid) n FROM replays " + W, ...args).toArray()[0].n;
        const rows = this.sql.exec("SELECT uid,MAX(name) name,MAX(tag) tag,GROUP_CONCAT(DISTINCT plat) plat,COUNT(*) n,MAX(apm) apm,ROUND(AVG(apm),1) avg,MAX(created) last,MIN(tier) t0,MAX(tier) t1,COUNT(DISTINCT ip) ips FROM replays " + W + " GROUP BY uid ORDER BY " + sort + " DESC LIMIT ? OFFSET ?", ...args, per, page * per).toArray();
        return json({ ok: true, n, per, page, rows });
      }
      if (a === "config" && request.method === "POST") {
        const b = await request.json().catch(() => ({}));
        const next = { ...this.get("cfg", {}) };
        for (const k of Object.keys(DEFAULTS)) if (k in b) next[k] = typeof DEFAULTS[k] === "boolean" ? !!b[k] : Math.max(0, Number(b[k]) || 0);
        this.put("cfg", next);
        this.pruneOld();
        return json({ ok: true, cfg: this.cfg() });
      }
      if (a === "purge" && request.method === "POST") {
        const b = await request.json().catch(() => ({}));
        if (b.all) this.sql.exec("DELETE FROM replays");
        else if (b.id) this.sql.exec("DELETE FROM replays WHERE id=?", Number(b.id));
        else if (b.uid) this.sql.exec("DELETE FROM replays WHERE uid=?", String(b.uid));
        else if (b.ip) this.sql.exec("DELETE FROM replays WHERE ip=?", String(b.ip));
        else if (b.name) { const [nm, t0] = String(b.name).trim().split("#"), tg = (t0 || "").replace(/m$/i, ""), pl = /m$/i.test(t0 || "") ? "m" : ""; this.sql.exec("DELETE FROM replays WHERE name=? AND (?='' OR tag=?) AND (?='' OR plat=?)", nm, tg, tg, pl, pl); }
        return json({ ok: true });
      }
      if (a === "ban" && request.method === "POST") {
        const b = await request.json().catch(() => ({}));
        const bans = new Set(this.get("bans", []));
        if (b.uid) { bans.add(String(b.uid)); this.sql.exec("DELETE FROM replays WHERE uid=?", String(b.uid)); }
        this.put("bans", [...bans].slice(-500));
        return json({ ok: true });
      }
      if (a === "notify" && request.method === "POST") { await this.notify("測試通知：管理後台通知設定正常。"); return json({ ok: true, line: !!(this.env.LINE_TOKEN && this.env.LINE_TO) }); }
      if (a === "resetToday" && request.method === "POST") { for (const k of ["conn", "lobby"]) this.put("c:" + today() + ":" + k, 0); this.put("capped:" + today(), false); this.put("warned:" + today(), false); return json({ ok: true }); }
      return json({ ok: false, why: "unknown" }, 404);
    }
    return json({ ok: false }, 404);
  }
}
