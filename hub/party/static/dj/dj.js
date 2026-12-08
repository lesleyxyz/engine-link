/*
 * Party mode: the DJ page (docs/party.md, "What the DJ sees").
 *
 * Served by the DJ server on 127.0.0.1 only, behind the DJ cookie. It refreshes
 * GET /dj/api/state every 3 s (with ?reference=<ref> when the DJ picked a load to measure
 * fits against) and at once after every write. Guests' names and messages show here: as
 * on the guest page, every string is set with textContent, never parsed as HTML, and a
 * link is made only from an http(s) URL.
 *
 * Each part of the page (top bar, reference, queue, played, declined, guests) is rebuilt
 * only when its own data changed, so a tooltip, an open dropdown or a selection survives
 * the refresh; ages ("5 min") are redrawn every 30 s.
 *
 * Writes are JSON POSTs with the X-Party header; the server's bodies are strict, so each
 * sends exactly its fields: requests {action, note}, guests {action}, session
 * {action, text}.
 */
"use strict";

(() => {
  const REFRESH_MS = 3000;
  const AGE_TICK_MS = 30000;
  const TOAST_MS = 4000;
  const MAX_VOTER_NAMES = 6;
  // The hub's limits (hub/party/service.py): longer text would be cut there without a word.
  const MAX_NOTE_CHARS = 120;
  const MAX_ANNOUNCEMENT_CHARS = 140;
  const MAX_TITLE_CHARS = 60;

  const FIT_LABELS = new Set(["great", "good", "ok", "clash", "unknown"]);
  const AVAILABILITY = new Set(["ready", "fetching", "failed", "unknown"]);
  const TUNNEL_STATES = new Set(["off", "starting", "up", "down", "error"]);
  const RELATION_TEXT = {
    same: "same key",
    adjacent: "adjacent",
    relative: "relative",
    diagonal: "diagonal",
    clash: "key clash",
  };
  const TUNNEL_TEXT = {
    off: "Tunnel off",
    starting: "Tunnel starting…",
    up: "Tunnel up",
    down: "Tunnel down",
    error: "Tunnel error",
  };

  // ------------------------------------------------------------------------------------
  // DOM
  // ------------------------------------------------------------------------------------

  function $(id) {
    const node = document.getElementById(id);
    if (!node) throw new Error("missing #" + id);
    return node;
  }

  const els = {
    title: $("title"),
    pausedBadge: $("paused-badge"),
    tunnelBadge: $("tunnel-badge"),
    tunnelUrl: $("tunnel-url"),
    tunnelError: $("tunnel-error"),
    pause: $("pause"),
    newParty: $("new-party"),
    lost: $("lost"),
    signin: $("signin"),
    qr: $("qr"),
    qrEmpty: $("qr-empty"),
    guestUrl: $("guest-url"),
    guestWaiting: $("guest-waiting"),
    copy: $("copy"),
    localUrl: $("local-url"),
    lanRow: $("lan-row"),
    lanUrl: $("lan-url"),
    stats: $("stats"),
    announceForm: $("announce-form"),
    announceInput: $("announce-input"),
    announceClear: $("announce-clear"),
    announceCurrent: $("announce-current"),
    announceCounter: $("announce-counter"),
    refSelect: $("reference-select"),
    refBody: $("reference-body"),
    queueBody: $("queue-body"),
    queueCount: $("queue-count"),
    queueEmpty: $("queue-empty"),
    playedBody: $("played-body"),
    playedCount: $("played-count"),
    playedEmpty: $("played-empty"),
    declinedBody: $("declined-body"),
    declinedCount: $("declined-count"),
    declinedEmpty: $("declined-empty"),
    guestsBody: $("guests-body"),
    guestsCount: $("guests-count"),
    guestsEmpty: $("guests-empty"),
    toast: $("toast"),
  };

  // Explicit bidi embeddings, overrides and isolates (U+202A-U+202E, U+2066-U+2069): with
  // them a name like "\u202Eevil" shows reversed. Right-to-left scripts display correctly
  // without them, so they are dropped from everything shown.
  const BIDI_CONTROLS = /[\u202A-\u202E\u2066-\u2069]/g;
  const clean = (text) => String(text).replace(BIDI_CONTROLS, "");

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text != null) node.textContent = clean(text);
    return node;
  }

  function clear(node) {
    while (node.firstChild) node.removeChild(node.firstChild);
  }

  function td(className, text) {
    return el("td", className, text);
  }

  // ------------------------------------------------------------------------------------
  // Formatting
  // ------------------------------------------------------------------------------------

  const isNum = (v) => typeof v === "number" && Number.isFinite(v);
  const isText = (v) => typeof v === "string" && v.length > 0;
  const pad2 = (n) => String(n).padStart(2, "0");
  const list = (v) => (Array.isArray(v) ? v : []);
  const chars = (text) => Array.from(text).length; // code points, as the hub counts

  // Text for the hub cut to its limit, or null when the DJ cancels: a cut is shown first,
  // so the DJ sees what the guests will get.
  function fitText(text, max, what) {
    if (chars(text) <= max) return text;
    const cut = Array.from(text).slice(0, max).join("").trimEnd();
    const ok = window.confirm(
      what + " can be at most " + max + " characters. Send it cut to:\n\n“" + cut + "”",
    );
    return ok ? cut : null;
  }

  function fmtBpm(bpm) {
    if (!isNum(bpm) || bpm <= 0) return "–";
    const rounded = Math.round(bpm * 10) / 10;
    return Number.isInteger(rounded) ? String(rounded) : rounded.toFixed(1);
  }

  function fmtLength(s) {
    if (!isNum(s) || s <= 0) return "–";
    const total = Math.round(s);
    const h = Math.floor(total / 3600);
    const m = Math.floor((total % 3600) / 60);
    const sec = total % 60;
    return h ? h + ":" + pad2(m) + ":" + pad2(sec) : m + ":" + pad2(sec);
  }

  function fmtClock(t) {
    if (!isNum(t)) return "";
    return new Date(t * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  }

  function fmtAge(t) {
    if (!isNum(t)) return "–";
    const s = Math.max(0, Date.now() / 1000 - t);
    if (s < 60) return "now";
    const m = Math.floor(s / 60);
    if (m < 60) return m + " min";
    return Math.floor(m / 60) + " h " + pad2(m % 60);
  }

  function fmtPct(v) {
    const r = Math.round(v * 10) / 10;
    if (r === 0) return "±0.0%";
    return (r > 0 ? "+" : "-") + Math.abs(r).toFixed(1) + "%";
  }

  function safeUrl(url) {
    return typeof url === "string" && /^https?:\/\//i.test(url) ? url : null;
  }

  // A short stable hash (FNV-1a) of the guest link: the QR image's cache key.
  function hash(text) {
    let h = 0x811c9dc5;
    for (let i = 0; i < text.length; i++) {
      h ^= text.charCodeAt(i);
      h = Math.imul(h, 0x01000193) >>> 0;
    }
    return h.toString(16).padStart(8, "0");
  }

  // ------------------------------------------------------------------------------------
  // API
  // ------------------------------------------------------------------------------------

  async function api(method, path, body) {
    const init = { method, credentials: "same-origin", cache: "no-store" };
    if (method !== "GET") {
      init.headers = { "Content-Type": "application/json", "X-Party": "1" };
      init.body = JSON.stringify(body);
    }
    let res;
    try {
      res = await fetch(path, init);
    } catch {
      els.lost.hidden = false;
      throw new Error("The hub does not answer.");
    }
    els.lost.hidden = true;
    let data = null;
    try {
      data = await res.json();
    } catch {
      data = null;
    }
    if (res.ok && data !== null && typeof data === "object") {
      els.signin.hidden = true;
      return data;
    }
    const code = data && isText(data.code) ? data.code : "";
    if (res.status === 401 || code === "forbidden") els.signin.hidden = false;
    const message = data && isText(data.error) ? data.error : "Error " + res.status;
    const err = new Error(message);
    err.status = res.status;
    err.code = code;
    throw err;
  }

  // ------------------------------------------------------------------------------------
  // Toast
  // ------------------------------------------------------------------------------------

  let toastTimer = 0;

  function toast(text, isError) {
    els.toast.textContent = clean(text);
    els.toast.className = "toast" + (isError ? " toast-error" : "");
    els.toast.hidden = false;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => {
      els.toast.hidden = true;
    }, TOAST_MS);
  }

  // ------------------------------------------------------------------------------------
  // Refresh
  // ------------------------------------------------------------------------------------

  const S = {
    state: null, // DjState
    reference: "", // the load the DJ picked; "" = the newest with a BPM or key
    sigs: {}, // part name -> JSON of the data it was last drawn from
    loading: false,
    again: false,
    timer: 0,
    writes: 0, // bumped around every write: a state fetched meanwhile may be stale
    qrKey: "", // hash of the guest link the QR image shows
    qrFailed: false,
    qrTries: 0,
  };

  async function refresh() {
    clearTimeout(S.timer);
    if (S.loading) {
      S.again = true;
      return;
    }
    S.loading = true;
    const writes = S.writes;
    try {
      const query = S.reference ? "?reference=" + encodeURIComponent(S.reference) : "";
      const st = await api("GET", "/dj/api/state" + query);
      if (writes !== S.writes) S.again = true;
      else render(st);
    } catch {
      // The banner (hub gone, or not signed in) says it; keep trying.
    } finally {
      S.loading = false;
      if (S.again) {
        S.again = false;
        refresh();
      } else {
        S.timer = setTimeout(refresh, REFRESH_MS);
      }
    }
  }

  // Draws a part when its data changed since the last time.
  function part(name, data, draw) {
    const sig = JSON.stringify(data);
    if (S.sigs[name] === sig) return;
    S.sigs[name] = sig;
    draw(S.state);
  }

  function render(st) {
    if (!st || !st.session || !st.tunnel) return;
    S.state = st;
    const tick = Math.floor(Date.now() / AGE_TICK_MS);
    part(
      "top",
      [st.session, st.tunnel, st.guest_url, st.local_guest_url, st.lan_guest_url],
      renderTop,
    );
    part("stats", st.stats, renderStats);
    part("reference", [st.reference, st.loads, S.reference], renderReference);
    // The supporter cells show Block or Unblock: redraw them when a block changes.
    const blocked = Array.from(blockedIds()).sort();
    part("queue", [st.queue, tick, blocked], renderQueue);
    part("played", [st.played, blocked], renderPlayed);
    part("declined", [st.declined, blocked], renderDeclined);
    // last_seen_at moves with every guest poll: bucket it so the table does not flicker.
    const guests = list(st.guests).map((g) => [
      g.id,
      g.name,
      g.requests,
      g.votes,
      g.blocked,
      isNum(g.last_seen_at) ? Math.floor(g.last_seen_at / 30) : 0,
    ]);
    part("guests", [guests, tick], renderGuests);
  }

  // ------------------------------------------------------------------------------------
  // Top bar, link, QR
  // ------------------------------------------------------------------------------------

  function setLink(a, url) {
    const safe = safeUrl(url);
    if (safe) {
      a.href = safe;
      a.textContent = safe;
      a.hidden = false;
    } else {
      a.removeAttribute("href");
      a.textContent = "";
      a.hidden = true;
    }
  }

  function renderTop(st) {
    const s = st.session;
    els.title.textContent = clean(s.title);
    document.title = "DJ · " + clean(s.title);
    els.pausedBadge.hidden = !s.paused;
    els.pause.textContent = s.paused ? "Resume requests" : "Pause requests";
    els.pause.setAttribute("aria-pressed", String(!!s.paused));
    els.pause.classList.toggle("is-on", !!s.paused);
    els.announceCurrent.textContent = isText(s.announcement)
      ? "Showing: “" + clean(s.announcement) + "”"
      : "No announcement.";
    els.announceClear.disabled = !isText(s.announcement);

    const t = st.tunnel;
    const state = TUNNEL_STATES.has(t.state) ? t.state : "off";
    els.tunnelBadge.className = "badge tunnel-" + state;
    els.tunnelBadge.textContent =
      TUNNEL_TEXT[state] + (t.mode && t.mode !== "off" ? " · " + t.mode : "");
    const facts = [];
    if (isNum(t.since)) facts.push("since " + fmtClock(t.since));
    if (isNum(t.pid)) facts.push("pid " + t.pid);
    els.tunnelBadge.title = facts.join(" · ");
    setLink(els.tunnelUrl, t.url);
    els.tunnelError.textContent = isText(t.error) ? clean(t.error) : "";
    els.tunnelError.title = isText(t.error) ? t.error : "";
    els.tunnelError.hidden = !isText(t.error);

    setLink(els.guestUrl, st.guest_url);
    els.guestWaiting.hidden = !!safeUrl(st.guest_url);
    els.guestWaiting.textContent =
      t.mode === "off" ? "No public link: the tunnel is off" : "Waiting for the tunnel…";
    els.copy.disabled = !safeUrl(st.guest_url);
    setLink(els.localUrl, st.local_guest_url);
    setLink(els.lanUrl, st.lan_guest_url);
    els.lanRow.hidden = !safeUrl(st.lan_guest_url);
    setQr(safeUrl(st.guest_url));
  }

  // The QR image changes only with the link (?v=<hash>): a quick tunnel's address is new
  // after every cloudflared restart, and a new party has a new code.
  function setQr(url) {
    const key = url ? hash(url) : "";
    if (key === S.qrKey && !S.qrFailed) return;
    if (key !== S.qrKey) S.qrTries = 0;
    S.qrKey = key;
    S.qrFailed = false;
    if (!url) {
      els.qr.hidden = true;
      els.qr.removeAttribute("src");
      els.qrEmpty.textContent = "No link yet";
      els.qrEmpty.hidden = false;
      return;
    }
    els.qr.src = "/dj/api/qr.svg?v=" + key + (S.qrTries ? "&try=" + S.qrTries : "");
    els.qr.hidden = false;
    els.qrEmpty.hidden = true;
  }

  els.qr.addEventListener("load", () => {
    els.qr.hidden = false;
    els.qrEmpty.hidden = true;
  });
  els.qr.addEventListener("error", () => {
    if (!els.qr.getAttribute("src")) return;
    // Missed it (the link changed under us, or the hub restarted): try on the next refresh.
    els.qr.hidden = true;
    els.qrEmpty.textContent = "QR code unavailable";
    els.qrEmpty.hidden = false;
    S.qrFailed = true;
    S.qrTries++;
    S.sigs.top = "";
  });

  function renderStats(st) {
    const s = st.stats;
    if (!s) {
      els.stats.textContent = "";
      return;
    }
    const parts = [
      [s.guests, "guest", "guests"],
      [s.requests, "request", "requests"],
      [s.queued, "queued", "queued"],
      [s.played, "played", "played"],
      [s.declined, "declined", "declined"],
      [s.votes, "upvote", "upvotes"],
    ].map(([n, one, many]) => (isNum(n) ? n : 0) + " " + (n === 1 ? one : many));
    els.stats.textContent = parts.join(" · ");
  }

  // ------------------------------------------------------------------------------------
  // Reference
  // ------------------------------------------------------------------------------------

  function loadLabel(load) {
    const parts = [load.title + " · " + load.artist];
    if (isNum(load.bpm)) parts.push(fmtBpm(load.bpm) + " BPM");
    if (isText(load.key)) parts.push(load.key);
    if (isText(load.peer)) parts.push(load.peer);
    parts.push(fmtClock(load.at));
    if (isNum(load.request_id)) parts.push("request");
    return parts.join(" · ");
  }

  function renderReference(st) {
    const loads = list(st.loads);
    if (S.reference && !loads.some((l) => l.ref === S.reference)) S.reference = "";
    const select = els.refSelect;
    clear(select);
    select.appendChild(new Option("Newest load with BPM or key", ""));
    for (const load of loads) select.appendChild(new Option(clean(loadLabel(load)), load.ref));
    select.value = S.reference;
    select.disabled = loads.length === 0;

    clear(els.refBody);
    const r = st.reference;
    if (!r) {
      els.refBody.appendChild(
        el("p", "empty", "No reference yet: fits show once a deck loads a track with a BPM or key."),
      );
      return;
    }
    const card = el("div", "reference-card");
    const names = el("div", "reference-names");
    names.appendChild(el("p", "track-title", r.title));
    names.appendChild(el("p", "track-artist", r.artist));
    card.appendChild(names);
    const facts = el("dl", "facts");
    const fact = (label, value) => {
      const box = el("div", "fact");
      box.appendChild(el("dt", null, label));
      box.appendChild(el("dd", null, value));
      facts.appendChild(box);
    };
    fact("BPM", fmtBpm(r.bpm));
    fact("Key", isText(r.key) ? r.key : "–");
    fact("Player", isText(r.peer) ? r.peer : "–");
    fact("Loaded", isNum(r.at) ? fmtClock(r.at) + " (" + fmtAge(r.at) + ")" : "–");
    card.appendChild(facts);
    els.refBody.appendChild(card);
  }

  els.refSelect.addEventListener("change", () => {
    S.reference = els.refSelect.value;
    S.sigs.reference = "";
    S.sigs.queue = "";
    refresh();
  });

  // ------------------------------------------------------------------------------------
  // Tables
  // ------------------------------------------------------------------------------------

  function trackCell(r) {
    const cell = el("td", "track");
    const box = el("div", "track-box");
    const thumb = el("div", "thumb");
    if (typeof r.art === "string" && /^https:\/\//i.test(r.art)) {
      const img = document.createElement("img");
      img.alt = "";
      img.loading = "lazy";
      img.referrerPolicy = "no-referrer";
      img.addEventListener("error", () => img.remove(), { once: true });
      img.src = r.art;
      thumb.appendChild(img);
    }
    box.appendChild(thumb);
    const names = el("div", "track-names");
    names.appendChild(el("p", "track-title", r.title));
    // The source rides on the artist line: a column of its own costs the table its width.
    const artist = el("p", "track-artist", r.artist);
    if (isText(r.source)) artist.appendChild(el("span", "track-source", " · " + r.source));
    names.appendChild(artist);
    box.appendChild(names);
    cell.appendChild(box);
    return cell;
  }

  function fitCell(fit) {
    const cell = el("td", "fit");
    if (!fit) {
      cell.appendChild(el("span", "fit-badge fit-unknown", "–"));
      return cell;
    }
    const label = FIT_LABELS.has(fit.label) ? fit.label : "unknown";
    const badge = el("span", "fit-badge fit-" + label, label);
    if (isNum(fit.score)) badge.title = "Fit " + fit.score + "/100";
    cell.appendChild(badge);
    if (isNum(fit.bpm_delta_pct)) cell.appendChild(el("span", "fit-delta", fmtPct(fit.bpm_delta_pct)));
    if (isText(fit.key_relation)) {
      const rel = RELATION_TEXT[fit.key_relation] || fit.key_relation;
      cell.appendChild(el("span", "fit-rel", rel));
    }
    return cell;
  }

  // Guest ids the guests table shows as blocked. The table holds the newest guests only,
  // so a supporter missing from it is taken as not blocked (the server has the last word).
  function blockedIds() {
    const ids = new Set();
    for (const g of list(S.state && S.state.guests)) if (g.blocked && isText(g.id)) ids.add(g.id);
    return ids;
  }

  function supportersCell(supporters) {
    const cell = el("td", "who");
    const all = list(supporters);
    const requesters = all.filter((s) => s.kind === "request");
    const voters = all.filter((s) => s.kind === "vote");
    const blocked = blockedIds();
    for (const s of requesters) {
      const line = el("div", "supporter");
      const name = el("span", "name", s.name);
      if (isNum(s.at)) name.title = "Requested at " + fmtClock(s.at);
      line.appendChild(name);
      line.appendChild(supporterBlockButton(s, blocked.has(s.guest_id)));
      if (isText(s.message)) line.appendChild(el("span", "msg", "“" + s.message + "”"));
      cell.appendChild(line);
    }
    if (voters.length) {
      const shown = voters.slice(0, MAX_VOTER_NAMES).map((s) => s.name);
      const more = voters.length - shown.length;
      const line = el(
        "div",
        "voters",
        "+" + voters.length + ": " + shown.join(", ") + (more > 0 ? " …" : ""),
      );
      line.title = voters.map((s) => s.name + (isNum(s.at) ? " · " + fmtClock(s.at) : "")).join("\n");
      cell.appendChild(line);
      cell.appendChild(voterBlockSelect(voters, blocked));
    }
    return cell;
  }

  // Block (or unblock) a requester right where their name shows: a guest who pushed
  // themself off the guests table (newest 500) can still be blocked here.
  function supporterBlockButton(s, isBlocked) {
    const action = isBlocked ? "unblock" : "block";
    const button = el(
      "button",
      "btn btn-small btn-supporter" + (isBlocked ? "" : " btn-quiet"),
      isBlocked ? "Unblock" : "Block",
    );
    button.type = "button";
    button.setAttribute("aria-label", (isBlocked ? "Unblock " : "Block ") + clean(s.name));
    button.addEventListener("click", () => supporterAction(s, action, button));
    return button;
  }

  // The voters, one option each: blocking one of many needs no button per name.
  function voterBlockSelect(voters, blocked) {
    const select = el("select", "input voter-block");
    select.setAttribute("aria-label", "Block or unblock a voter");
    select.appendChild(new Option("Block a voter…", ""));
    voters.forEach((s, i) => {
      const isBlocked = blocked.has(s.guest_id);
      const label = (isBlocked ? "Unblock " : "Block ") + clean(s.name);
      select.appendChild(new Option(label, String(i)));
    });
    select.addEventListener("change", () => {
      const s = voters[Number(select.value)];
      select.value = "";
      if (!s) return;
      supporterAction(s, blocked.has(s.guest_id) ? "unblock" : "block", select);
    });
    return select;
  }

  function supporterAction(s, action, control) {
    if (!isText(s.guest_id)) return;
    const name = clean(s.name);
    if (
      action === "block" &&
      !window.confirm("Block " + name + "?\nThey can still look and search, but no longer request or vote.")
    ) {
      return;
    }
    guestAction({ id: s.guest_id, name: s.name }, action, control);
  }

  function availabilityCell(r) {
    const cell = el("td", "avail");
    const status = AVAILABILITY.has(r.availability) ? r.availability : "unknown";
    const badge = el("span", "avail-badge avail-" + status, status);
    if (isText(r.availability_note)) badge.title = r.availability_note;
    cell.appendChild(badge);
    return cell;
  }

  // actions: [action, label, extra class, shown text (the label when absent)].
  function actionsCell(r, actions) {
    const cell = el("td", "actions");
    for (const [action, label, extra, shown] of actions) {
      const button = el("button", "btn btn-small" + (extra ? " " + extra : ""), shown || label);
      button.type = "button";
      button.title = label;
      button.setAttribute("aria-label", clean(label + ": " + r.title));
      button.addEventListener("click", () => requestAction(r, action, button));
      cell.appendChild(button);
    }
    return cell;
  }

  function renderQueue(st) {
    const rows = list(st.queue);
    clear(els.queueBody);
    for (const r of rows) {
      const tr = el("tr", r.pinned ? "is-pinned" : "");
      const pos = td("num pos", isNum(r.position) ? String(r.position) : "–");
      if (r.pinned) pos.appendChild(el("span", "pin", "next"));
      tr.appendChild(pos);
      tr.appendChild(trackCell(r));
      tr.appendChild(td("num", fmtBpm(r.bpm)));
      tr.appendChild(td("key", isText(r.key) ? r.key : "–"));
      tr.appendChild(td("num", fmtLength(r.length_s)));
      tr.appendChild(fitCell(r.fit));
      tr.appendChild(td("num votes", isNum(r.votes) ? String(r.votes) : "0"));
      tr.appendChild(supportersCell(r.supporters));
      tr.appendChild(availabilityCell(r));
      const age = td("num age", fmtAge(r.created_at));
      age.title = "Requested at " + fmtClock(r.created_at);
      tr.appendChild(age);
      tr.appendChild(
        actionsCell(r, [
          r.pinned ? ["unpin", "Unpin"] : ["pin", "Pin", "btn-pin"],
          ["played", "Played"],
          ["decline", "Decline"],
          ["remove", "Remove", "btn-quiet btn-icon", "×"],
        ]),
      );
      els.queueBody.appendChild(tr);
    }
    els.queueCount.textContent = String(rows.length);
    els.queueEmpty.hidden = rows.length > 0;
  }

  function renderPlayed(st) {
    const rows = list(st.played);
    clear(els.playedBody);
    for (const r of rows) {
      const tr = el("tr");
      tr.appendChild(td("num", fmtClock(r.played_at)));
      tr.appendChild(trackCell(r));
      tr.appendChild(td("num", fmtBpm(r.bpm)));
      tr.appendChild(td("key", isText(r.key) ? r.key : "–"));
      tr.appendChild(td("num votes", isNum(r.votes) ? String(r.votes) : "0"));
      if (r.dj_pick === true) {
        tr.appendChild(td("who pick", "DJ's pick"));
        tr.appendChild(actionsCell(r, [["remove", "Remove"]]));
      } else {
        tr.appendChild(supportersCell(r.supporters));
        tr.appendChild(actionsCell(r, [["unplay", "Unplay"]]));
      }
      els.playedBody.appendChild(tr);
    }
    els.playedCount.textContent = String(rows.length);
    els.playedEmpty.hidden = rows.length > 0;
  }

  function renderDeclined(st) {
    const rows = list(st.declined);
    clear(els.declinedBody);
    for (const r of rows) {
      const tr = el("tr");
      tr.appendChild(trackCell(r));
      tr.appendChild(td("note", isText(r.dj_note) ? r.dj_note : "–"));
      tr.appendChild(td("num votes", isNum(r.votes) ? String(r.votes) : "0"));
      tr.appendChild(supportersCell(r.supporters));
      tr.appendChild(actionsCell(r, [["restore", "Restore"]]));
      els.declinedBody.appendChild(tr);
    }
    els.declinedCount.textContent = String(rows.length);
    els.declinedEmpty.hidden = rows.length > 0;
  }

  function renderGuests(st) {
    const rows = list(st.guests);
    clear(els.guestsBody);
    for (const g of rows) {
      const tr = el("tr", g.blocked ? "is-blocked" : "");
      const name = td("guest-name");
      name.appendChild(el("span", "name", g.name));
      if (g.blocked) name.appendChild(el("span", "badge badge-blocked", "blocked"));
      if (isNum(g.created_at)) name.title = "Joined at " + fmtClock(g.created_at);
      tr.appendChild(name);
      tr.appendChild(td("num", isNum(g.requests) ? String(g.requests) : "0"));
      tr.appendChild(td("num", isNum(g.votes) ? String(g.votes) : "0"));
      const seen = td("num age", fmtAge(g.last_seen_at));
      seen.title = "Last seen at " + fmtClock(g.last_seen_at);
      tr.appendChild(seen);
      const cell = td("actions");
      const action = g.blocked ? "unblock" : "block";
      const button = el(
        "button",
        "btn btn-small" + (g.blocked ? "" : " btn-quiet"),
        g.blocked ? "Unblock" : "Block",
      );
      button.type = "button";
      button.setAttribute("aria-label", (g.blocked ? "Unblock " : "Block ") + g.name);
      button.addEventListener("click", () => guestAction(g, action, button));
      cell.appendChild(button);
      tr.appendChild(cell);
      els.guestsBody.appendChild(tr);
    }
    els.guestsCount.textContent = String(rows.length);
    els.guestsEmpty.hidden = rows.length > 0;
  }

  // ------------------------------------------------------------------------------------
  // Writes
  // ------------------------------------------------------------------------------------

  async function write(path, body, button, done) {
    if (button) {
      if (button.disabled) return null;
      button.disabled = true;
    }
    S.writes++;
    try {
      const result = await api("POST", path, body);
      if (done) toast(done, false);
      return result;
    } catch (err) {
      toast(err && err.message ? err.message : "That did not work.", true);
      return null;
    } finally {
      S.writes++;
      if (button) button.disabled = false;
      refresh();
    }
  }

  const DONE_TEXT = {
    pin: "Pinned as next",
    unpin: "Unpinned",
    played: "Marked played",
    unplay: "Back in the queue",
    decline: "Declined",
    restore: "Back in the queue",
    remove: "Removed",
  };

  async function requestAction(r, action, button) {
    let note = null;
    const title = clean(r.title);
    if (action === "decline") {
      const answer = window.prompt("Decline “" + title + "”?\nA note for the guest (optional):", "");
      if (answer === null) return;
      const text = answer.trim();
      note = text ? fitText(text, MAX_NOTE_CHARS, "The note") : null;
      if (text && note === null) return;
    } else if (action === "remove") {
      if (!window.confirm("Remove “" + title + "” from tonight's list?")) return;
    }
    if (!Number.isInteger(r.id)) return;
    await write("/dj/api/requests/" + r.id, { action, note }, button, DONE_TEXT[action]);
  }

  async function guestAction(g, action, button) {
    if (!isText(g.id)) return;
    await write(
      "/dj/api/guests/" + encodeURIComponent(g.id),
      { action },
      button,
      (action === "block" ? "Blocked " : "Unblocked ") + g.name,
    );
  }

  async function session(action, text, button, done) {
    return write("/dj/api/session", { action, text }, button, done);
  }

  els.pause.addEventListener("click", () => {
    const paused = !!(S.state && S.state.session.paused);
    session(
      paused ? "resume" : "pause",
      null,
      els.pause,
      paused ? "Requests open again" : "Requests paused",
    );
  });

  els.title.addEventListener("click", () => {
    const current = S.state ? S.state.session.title : "";
    const answer = window.prompt("Party title", current);
    if (answer === null) return;
    const typed = answer.trim();
    if (!typed) return;
    const title = fitText(typed, MAX_TITLE_CHARS, "The title");
    if (title === null || title === current) return;
    session("rename", title, els.title, "Renamed");
  });

  els.newParty.addEventListener("click", async () => {
    const ok = window.confirm(
      "Start a new party?\n\nThe queue starts empty, the party code changes (the old QR " +
        "link stops working) and every guest joins again. Tonight's export stays with " +
        "the old party: export it first if you want it.",
    );
    if (!ok) return;
    const current = S.state ? S.state.session.title : "";
    const answer = window.prompt("Title of the new party (empty: the default title)", current);
    if (answer === null) return;
    const typed = answer.trim();
    const title = typed ? fitText(typed, MAX_TITLE_CHARS, "The title") : null;
    if (typed && title === null) return;
    const result = await session("new", title, els.newParty, "New party started");
    if (result) {
      S.reference = "";
      S.sigs = {};
    }
  });

  els.announceForm.addEventListener("submit", async (event) => {
    event.preventDefault();
    const typed = els.announceInput.value.trim();
    if (!typed) {
      els.announceInput.focus();
      return;
    }
    const text = fitText(typed, MAX_ANNOUNCEMENT_CHARS, "An announcement");
    if (text === null) return;
    const result = await session("announce", text, null, "Announcement sent");
    if (result) {
      els.announceInput.value = "";
      updateAnnounceCounter();
    }
  });

  function updateAnnounceCounter() {
    const used = chars(els.announceInput.value);
    els.announceCounter.textContent = used + "/" + MAX_ANNOUNCEMENT_CHARS;
    els.announceCounter.classList.toggle("is-full", used >= MAX_ANNOUNCEMENT_CHARS);
  }

  els.announceInput.maxLength = MAX_ANNOUNCEMENT_CHARS;
  els.announceInput.addEventListener("input", updateAnnounceCounter);
  updateAnnounceCounter();

  els.announceClear.addEventListener("click", () => {
    session("announce", "", els.announceClear, "Announcement cleared");
  });

  // ------------------------------------------------------------------------------------
  // Copy
  // ------------------------------------------------------------------------------------

  async function copyText(text) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      // No clipboard API (or refused): the old way.
    }
    const area = document.createElement("textarea");
    area.value = text;
    area.setAttribute("readonly", "");
    area.className = "offscreen";
    document.body.appendChild(area);
    area.select();
    let ok = false;
    try {
      ok = document.execCommand("copy");
    } catch {
      ok = false;
    }
    area.remove();
    return ok;
  }

  els.copy.addEventListener("click", async () => {
    const url = S.state && safeUrl(S.state.guest_url);
    if (!url) return;
    const ok = await copyText(url);
    toast(ok ? "Guest link copied" : "Copy failed: select the link and copy it", !ok);
  });

  refresh();
})();
