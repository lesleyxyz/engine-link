/*
 * Party mode: the guest page (docs/party.md, "What guests see").
 *
 * One plain script, no build step. The guest server sends a strict Content-Security-Policy
 * (this origin's scripts and styles only), and everything the server returns started with
 * a stranger on the internet (names, messages) or a provider (titles, covers): the page is
 * built with createElement and every string is set with textContent, never parsed as HTML.
 * Covers are used only when they are https:// URLs.
 *
 * Flow: GET /api/state decides between the join screen (me == null) and the app. The app
 * polls GET /api/queue every 8 s while the page is visible (quick tunnels carry no
 * server-sent events), stops while it is hidden, and polls at once after every write.
 * Writes are JSON with the X-Party header, which a cross-site form cannot send. A 401
 * anywhere means the guest cookie is gone or belongs to an earlier party: back to the
 * join screen. A network error shows a small offline banner; polling goes on.
 *
 * The party code (?k= from the QR link) and the last name are kept in localStorage, so a
 * reload without the code still joins and the name is prefilled.
 */
"use strict";

(() => {
  const POLL_MS = 8000;
  const POLL_JITTER_MS = 1200; // spread the polls of a room full of phones
  const SEARCH_DEBOUNCE_MS = 350;
  const SEARCH_MIN_CHARS = 2;
  const PENDING_AGAIN_MS = 1500;
  const NAME_MAX_CHARS = 24;
  const CODE_MAX_CHARS = 128;
  const TOAST_MS = 3800;
  const WITHDRAW_CONFIRM_MS = 4000;
  const CELEBRATE_MS = 60000;
  const LIBRARY_SOURCE = "DJ's library";
  // The hub lists at most this many queued requests (GUEST_QUEUE_SHOWN in service.py): a
  // full list may leave some out, so a request missing from it is not known to be gone.
  const QUEUE_SHOWN_MAX = 300;

  const KEY_CODE = "party.code";
  const KEY_NAME = "party.name";
  const KEY_CELEBRATED = "party.celebrated";

  // ------------------------------------------------------------------------------------
  // Storage: localStorage throws when disabled (some private modes); the page works on.
  // ------------------------------------------------------------------------------------

  function load(key) {
    try {
      return window.localStorage.getItem(key);
    } catch {
      return null;
    }
  }

  function save(key, value) {
    try {
      if (value == null || value === "") window.localStorage.removeItem(key);
      else window.localStorage.setItem(key, value);
    } catch {
      // not available: nothing to keep
    }
  }

  // ------------------------------------------------------------------------------------
  // DOM
  // ------------------------------------------------------------------------------------

  function $(id) {
    const node = document.getElementById(id);
    if (!node) throw new Error("missing #" + id);
    return node;
  }

  const els = {
    offline: $("offline"),
    loading: $("loading"),
    loadingText: $("loading-text"),
    join: $("join"),
    joinTitle: $("join-title"),
    joinForm: $("join-form"),
    joinName: $("join-name"),
    joinButton: $("join-button"),
    joinError: $("join-error"),
    joinNoCode: $("join-nocode"),
    app: $("app"),
    title: $("party-title"),
    meButton: $("me-button"),
    meName: $("me-name"),
    tablist: $("tabs"),
    tabs: { search: $("tab-search"), queue: $("tab-queue"), tonight: $("tab-tonight") },
    panels: { search: $("panel-search"), queue: $("panel-queue"), tonight: $("panel-tonight") },
    queueCount: $("queue-count"),
    celebrate: $("banner-celebrate"),
    celebrateText: $("celebrate-text"),
    celebrateClose: $("celebrate-close"),
    next: $("banner-next"),
    nextText: $("next-text"),
    paused: $("banner-paused"),
    blocked: $("banner-blocked"),
    announce: $("banner-announce"),
    announceText: $("announce-text"),
    searchForm: $("search-form"),
    searchInput: $("search-input"),
    searchStatus: $("search-status"),
    limitsSearch: $("limits-search"),
    results: $("results"),
    nowCard: $("now-card"),
    nowBody: $("now-body"),
    limitsQueue: $("limits-queue"),
    queueList: $("queue-list"),
    queueEmpty: $("queue-empty"),
    mineSection: $("mine-section"),
    mineList: $("mine-list"),
    playedList: $("played-list"),
    playedEmpty: $("played-empty"),
    requestSheet: $("request-sheet"),
    requestForm: $("request-form"),
    requestTrack: $("request-track"),
    requestMessageWrap: $("request-message-wrap"),
    requestMessage: $("request-message"),
    requestCounter: $("request-counter"),
    requestError: $("request-error"),
    requestCancel: $("request-cancel"),
    requestSend: $("request-send"),
    nameSheet: $("name-sheet"),
    nameForm: $("name-form"),
    nameInput: $("name-input"),
    nameError: $("name-error"),
    nameCancel: $("name-cancel"),
    nameSave: $("name-save"),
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

  function showError(node, text) {
    node.textContent = clean(text);
    node.hidden = false;
  }

  function hideError(node) {
    node.textContent = "";
    node.hidden = true;
  }

  // ------------------------------------------------------------------------------------
  // Formatting
  // ------------------------------------------------------------------------------------

  const isNum = (v) => typeof v === "number" && Number.isFinite(v);
  const isText = (v) => typeof v === "string" && v.length > 0;
  const chars = (text) => Array.from(text).length; // code points, as the server counts
  const pad2 = (n) => String(n).padStart(2, "0");
  const plural = (n, one, many) => n + " " + (n === 1 ? one : many);

  function fmtLength(s) {
    if (!isNum(s) || s <= 0) return null;
    const total = Math.round(s);
    const h = Math.floor(total / 3600);
    const m = Math.floor((total % 3600) / 60);
    const sec = total % 60;
    return h ? h + ":" + pad2(m) + ":" + pad2(sec) : m + ":" + pad2(sec);
  }

  function fmtBpm(bpm) {
    return isNum(bpm) && bpm > 0 ? Math.round(bpm) + " BPM" : null;
  }

  function fmtWait(s) {
    const total = Math.max(0, Math.ceil(s));
    return total < 60 ? total + " s" : Math.floor(total / 60) + ":" + pad2(total % 60);
  }

  function fmtClock(t) {
    if (!isNum(t)) return "";
    return new Date(t * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  }

  // "Anna, Tom +2" from requested_by and more_requesters (empty with show_requesters off).
  function requesters(r) {
    const names = Array.isArray(r.requested_by) ? r.requested_by.filter(isText) : [];
    if (!names.length) return "";
    const more = isNum(r.more_requesters) && r.more_requesters > 0 ? " +" + r.more_requesters : "";
    return names.join(", ") + more;
  }

  // "Requested by Anna, Tom", or "DJ's pick" for a played track nobody requested.
  function byline(r) {
    if (r.dj_pick === true) return "DJ's pick";
    const who = requesters(r);
    return who ? "Requested by " + who : "";
  }

  // ------------------------------------------------------------------------------------
  // State
  // ------------------------------------------------------------------------------------

  const S = {
    code: null, // the party code (?k=), kept in localStorage
    state: null, // GuestState
    joined: false,
    queue: null, // QueueAnswer
    queueSig: "",
    tab: "search",
    query: "", // what the results are for
    results: [], // GuestTrack[]
    voted: new Map(), // request id -> this guest supports it (the queue, then our writes)
    mine: new Set(), // request ids this guest requested
    busy: new Set(), // writes in flight: "vote:<id>", "req:<ref>", "withdraw:<id>"
    cooldownUntil: 0, // Date.now() ms when the guest may request again
    confirmWithdraw: null, // request id waiting for its second tap
    celebrated: new Set(), // request ids "Your song is up!" was shown for
    celebratedSession: null,
    writes: 0, // bumped around every write: a queue answer fetched meanwhile may be stale
  };

  // ------------------------------------------------------------------------------------
  // API
  // ------------------------------------------------------------------------------------

  class ApiError extends Error {
    constructor(status, code, message, retryAfter) {
      super(message);
      this.status = status;
      this.code = code;
      this.retryAfter = retryAfter;
    }
  }

  const isAbort = (err) => !!err && err.name === "AbortError";
  const unreachable = () =>
    new ApiError(0, "network", "The party can't be reached right now. Trying again…", null);

  async function api(method, path, body, signal) {
    const init = { method, credentials: "same-origin", cache: "no-store", signal };
    if (method !== "GET") {
      init.headers = { "Content-Type": "application/json", "X-Party": "1" };
      if (body !== undefined) init.body = JSON.stringify(body);
    }
    let res;
    try {
      res = await fetch(path, init);
    } catch (err) {
      if (isAbort(err)) throw err;
      setOffline(true);
      throw new ApiError(0, "network", "No connection. Trying again…", null);
    }
    let data = null;
    if (res.status !== 204) {
      try {
        data = await res.json();
      } catch (err) {
        if (isAbort(err)) throw err;
        data = null;
      }
    }
    const isObject = data !== null && typeof data === "object";
    if (res.ok) {
      // A Wi-Fi login page or a proxy can answer 200 with HTML: that is not the party.
      if (res.status !== 204 && !isObject) {
        setOffline(true);
        throw unreachable();
      }
      setOffline(false);
      return data;
    }
    if (!isObject && res.status >= 500) {
      // Cloudflare's own error page: the tunnel answers but the hub does not.
      setOffline(true);
      throw unreachable();
    }
    setOffline(false);
    const code = isObject && isText(data.code) ? data.code : "http_" + res.status;
    const message =
      isObject && isText(data.error) ? data.error : "Something went wrong (" + res.status + ").";
    let retry = isObject && isNum(data.retry_after_s) ? data.retry_after_s : null;
    if (retry == null) {
      const header = Number(res.headers.get("Retry-After"));
      if (header > 0) retry = header;
    }
    if (res.status === 401) onNotJoined();
    throw new ApiError(res.status, code, message, retry);
  }

  function errorText(err) {
    if (!err) return "Something went wrong.";
    let text = err.message || "Something went wrong.";
    if (err.status === 429 && isNum(err.retryAfter) && err.retryAfter > 0) {
      text += " (wait " + fmtWait(err.retryAfter) + ")";
    }
    return text;
  }

  function setOffline(on) {
    els.offline.hidden = !on;
  }

  // ------------------------------------------------------------------------------------
  // Toast
  // ------------------------------------------------------------------------------------

  let toastTimer = 0;

  function toast(text, kind) {
    els.toast.textContent = clean(text);
    els.toast.className = "toast" + (kind ? " toast-" + kind : "");
    els.toast.hidden = false;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => {
      els.toast.hidden = true;
    }, TOAST_MS);
  }

  function report(err) {
    if (err && err.code === "not_joined") return; // the join screen says it
    toast(errorText(err), "error");
  }

  // ------------------------------------------------------------------------------------
  // Screens, sheets, tabs
  // ------------------------------------------------------------------------------------

  function showScreen(name) {
    els.loading.hidden = name !== "loading";
    els.join.hidden = name !== "join";
    els.app.hidden = name !== "app";
  }

  function openSheet(dialog) {
    if (typeof dialog.showModal === "function") {
      if (!dialog.open) dialog.showModal();
    } else {
      dialog.setAttribute("open", "");
    }
  }

  function closeSheet(dialog) {
    if (typeof dialog.close === "function") {
      if (dialog.open) dialog.close();
    } else {
      dialog.removeAttribute("open");
    }
  }

  const sheetOpen = (dialog) => dialog.hasAttribute("open");

  const TAB_ORDER = ["search", "queue", "tonight"];

  function showTab(name) {
    S.tab = name;
    for (const key of TAB_ORDER) {
      const on = key === name;
      els.tabs[key].setAttribute("aria-selected", String(on));
      els.tabs[key].tabIndex = on ? 0 : -1;
      els.panels[key].hidden = !on;
    }
  }

  function setTitle(title) {
    const text = isText(title) ? clean(title) : "Song requests";
    document.title = text;
    els.title.textContent = text;
    els.joinTitle.textContent = text;
  }

  // ------------------------------------------------------------------------------------
  // Track pieces
  // ------------------------------------------------------------------------------------

  function cover(art, className) {
    const box = el("div", "cover" + (className ? " " + className : ""));
    if (typeof art === "string" && /^https:\/\//i.test(art)) {
      const img = document.createElement("img");
      img.alt = "";
      img.loading = "lazy";
      img.decoding = "async";
      img.referrerPolicy = "no-referrer";
      img.addEventListener(
        "error",
        () => {
          img.remove();
          box.classList.add("cover-ph");
        },
        { once: true },
      );
      img.src = art;
      box.appendChild(img);
    } else {
      box.classList.add("cover-ph");
    }
    return box;
  }

  function chip(parent, text, className, label) {
    if (!text) return;
    const node = el("span", "chip" + (className ? " " + className : ""), text);
    if (label) node.setAttribute("aria-label", label);
    parent.appendChild(node);
  }

  // Title, artist and chips. opts.length / opts.source add those chips (search results).
  function trackBody(t, opts) {
    const body = el("div", "track-body");
    body.appendChild(el("p", "track-title", t.title));
    body.appendChild(el("p", "track-artist", t.artist));
    const chips = el("div", "chips");
    chip(chips, fmtBpm(t.bpm));
    if (isText(t.key)) chip(chips, t.key, "chip-key", "Key " + t.key);
    if (opts && opts.length) {
      const length = fmtLength(t.length_s);
      if (length) chip(chips, length, null, "Length " + length);
    }
    if (t.explicit) chip(chips, "E", "chip-explicit", "Explicit");
    if (opts && opts.source && isText(t.source)) {
      chip(chips, t.source, t.source === LIBRARY_SOURCE ? "chip-lib" : "chip-source");
    }
    if (chips.firstChild) body.appendChild(chips);
    return body;
  }

  // The +1 toggle for a queued request (a static count on the guest's own request).
  function voteControl(id, votes, title) {
    const count = isNum(votes) ? votes : 0;
    if (S.mine.has(id)) {
      const box = el("span", "vote vote-static");
      box.setAttribute("role", "img");
      box.setAttribute("aria-label", plural(count, "vote", "votes"));
      box.appendChild(el("span", "vote-label", "votes"));
      box.appendChild(el("span", "vote-count", String(count)));
      return box;
    }
    const on = S.voted.get(id) === true;
    const button = el("button", "vote" + (on ? " on" : ""));
    button.type = "button";
    button.setAttribute("aria-pressed", String(on));
    button.setAttribute("aria-label", "+1 for " + title + ", " + plural(count, "vote", "votes"));
    button.appendChild(el("span", "vote-label", "+1"));
    button.appendChild(el("span", "vote-count", String(count)));
    button.disabled = S.busy.has("vote:" + id) || isBlocked();
    button.addEventListener("click", () => vote(id, !on));
    return button;
  }

  function stateButton(text, className) {
    const button = el("button", "btn btn-state " + className, text);
    button.type = "button";
    button.disabled = true;
    return button;
  }

  // ------------------------------------------------------------------------------------
  // Join and rename
  // ------------------------------------------------------------------------------------

  function readCode() {
    let code = null;
    try {
      code = new URLSearchParams(window.location.search).get("k");
    } catch {
      code = null;
    }
    code = code ? code.trim().slice(0, CODE_MAX_CHARS) : "";
    if (code) {
      save(KEY_CODE, code);
      return code;
    }
    return load(KEY_CODE);
  }

  function showJoin() {
    S.joined = false;
    clearTimeout(pollTimer);
    closeSheet(els.requestSheet);
    closeSheet(els.nameSheet);
    const st = S.state;
    setTitle(st ? st.title : null);
    const noCode = (!st || st.code_required) && !S.code;
    els.joinForm.hidden = noCode;
    els.joinNoCode.hidden = !noCode;
    if (!els.joinName.value) els.joinName.value = load(KEY_NAME) || "";
    showScreen("join");
  }

  function onNotJoined() {
    if (S.state) S.state = Object.assign({}, S.state, { me: null });
    S.queue = null;
    S.queueSig = "";
    S.mine.clear();
    S.voted.clear();
    showJoin();
  }

  function validName(name, errorNode) {
    if (!name) {
      showError(errorNode, "Type your name first.");
      return false;
    }
    if (chars(name) > NAME_MAX_CHARS) {
      showError(errorNode, "At most " + NAME_MAX_CHARS + " characters, please.");
      return false;
    }
    return true;
  }

  // Keeps a button disabled for a rate limit's wait, counting down on its label.
  function holdButton(button, seconds, label) {
    const until = Date.now() + seconds * 1000;
    button.disabled = true;
    const tick = () => {
      const left = (until - Date.now()) / 1000;
      if (left <= 0) {
        button.textContent = label;
        button.disabled = false;
        return;
      }
      button.textContent = "Wait " + fmtWait(left);
      setTimeout(tick, 500);
    };
    tick();
  }

  async function join(event) {
    event.preventDefault();
    if (els.joinButton.disabled) return;
    const name = els.joinName.value.trim();
    hideError(els.joinError);
    if (!validName(name, els.joinError)) return;
    // Kept even if this join fails: after scanning the QR code again it is still there.
    save(KEY_NAME, name);
    els.joinButton.disabled = true;
    let wait = 0;
    try {
      const code = S.state && !S.state.code_required ? null : S.code;
      const st = await api("POST", "/api/join", { name, code: code || null });
      enterApp(st);
    } catch (err) {
      if (err.code === "bad_code") {
        // The stored code is from an earlier party (or mistyped): only the QR code helps.
        S.code = null;
        save(KEY_CODE, null);
        showJoin();
      } else if (err.code === "bad_name") {
        showError(els.joinError, err.message);
      } else if (err.status === 429) {
        wait = isNum(err.retryAfter) && err.retryAfter > 0 ? err.retryAfter : 10;
        showError(els.joinError, errorText(err));
      } else {
        showError(els.joinError, errorText(err));
      }
    } finally {
      if (wait > 0) holdButton(els.joinButton, wait, "Join");
      else els.joinButton.disabled = false;
    }
  }

  function enterApp(st) {
    S.joined = true;
    applyState(st);
    if (!S.joined) return; // applyState went back to the join screen
    showScreen("app");
    showTab(S.tab);
    pollNow();
  }

  function openRename() {
    if (isBlocked()) return;
    const me = S.state && S.state.me;
    els.nameInput.value = me ? me.name : load(KEY_NAME) || "";
    hideError(els.nameError);
    openSheet(els.nameSheet);
    els.nameInput.focus();
    els.nameInput.select();
  }

  async function rename(event) {
    event.preventDefault();
    if (els.nameSave.disabled) return;
    const name = els.nameInput.value.trim();
    hideError(els.nameError);
    if (!validName(name, els.nameError)) return;
    const me = S.state && S.state.me;
    if (me && me.name === name) {
      closeSheet(els.nameSheet);
      return;
    }
    els.nameSave.disabled = true;
    try {
      const st = await api("POST", "/api/name", { name });
      save(KEY_NAME, name);
      closeSheet(els.nameSheet);
      applyState(st);
      toast("Hi " + name + "!");
      pollNow();
    } catch (err) {
      if (!isAbort(err)) showError(els.nameError, errorText(err));
    } finally {
      els.nameSave.disabled = false;
    }
  }

  // ------------------------------------------------------------------------------------
  // Party state: banners, limits
  // ------------------------------------------------------------------------------------

  function applyState(st) {
    if (!st || typeof st !== "object") return;
    const previous = S.state;
    S.state = st;
    if (previous && previous.session_id !== st.session_id) newParty();
    if (S.celebratedSession !== st.session_id) loadCelebrated(st.session_id);
    setTitle(st.title);
    if (!st.me) {
      showJoin();
      return;
    }
    const left = isNum(st.me.cooldown_left_s) ? st.me.cooldown_left_s : 0;
    S.cooldownUntil = left > 0 ? Date.now() + left * 1000 : 0;
    els.meName.textContent = clean(st.me.name);
    els.meButton.disabled = !!st.me.blocked;
    els.meButton.setAttribute(
      "aria-label",
      "Your name: " + clean(st.me.name) + (st.me.blocked ? "" : ". Change it"),
    );
    if (st.me.blocked) closeSheet(els.nameSheet);
    renderBanners();
    renderLimits();
    refreshResultActions(false);
    renderQueue(false); // its +1 and Withdraw buttons follow a block or unblock
  }

  // The DJ started a new party: requests, votes and celebrations of the old one are gone.
  function newParty() {
    S.queue = null;
    S.queueSig = "";
    S.mine.clear();
    S.voted.clear();
    S.results = [];
    renderResults();
    if (S.query) search(S.query, false);
  }

  // The DJ blocked this guest: no requests, votes, withdrawals or renames (the hub refuses
  // them all), so their controls show disabled instead of failing on a tap.
  function isBlocked() {
    const st = S.state;
    return !!(st && st.me && st.me.blocked);
  }

  function requestsOpen() {
    const st = S.state;
    return !!(st && st.me && !st.paused && !st.me.blocked);
  }

  function cooldownLeft() {
    return Math.max(0, Math.ceil((S.cooldownUntil - Date.now()) / 1000));
  }

  function limitsText() {
    const me = S.state && S.state.me;
    if (!me) return "";
    let text = me.open_requests + " of " + me.max_open + " requests open";
    const left = cooldownLeft();
    if (left > 0) text += " · next request in " + fmtWait(left);
    return text;
  }

  function renderLimits() {
    const text = limitsText();
    els.limitsSearch.textContent = text;
    els.limitsQueue.textContent = text;
  }

  // Why a new request would be refused right now, or null (the server has the last word).
  function requestBlocker() {
    const st = S.state;
    if (!st || !st.me) return "Join first.";
    if (st.me.blocked) return "Requests are off for you tonight.";
    if (st.paused) return "Requests are paused.";
    if (st.me.open_requests >= st.me.max_open) {
      return (
        "You have " +
        plural(st.me.open_requests, "request", "requests") +
        " waiting. Request again when one is played."
      );
    }
    const left = cooldownLeft();
    if (left > 0) return "You can request again in " + fmtWait(left) + ".";
    return null;
  }

  function renderBanners() {
    const st = S.state;
    const me = st && st.me;
    els.paused.hidden = !(st && st.paused);
    els.blocked.hidden = !(me && me.blocked);
    const announcement = st && isText(st.announcement) ? st.announcement.trim() : "";
    els.announceText.textContent = clean(announcement);
    els.announce.hidden = !announcement;
    const next =
      S.queue && Array.isArray(S.queue.queue)
        ? S.queue.queue.find((r) => r.mine && r.position === 1)
        : null;
    els.nextText.textContent = next ? clean(next.title + " · " + next.artist) : "";
    els.next.hidden = !next || !els.celebrate.hidden;
  }

  // ------------------------------------------------------------------------------------
  // "Your song is up!"
  // ------------------------------------------------------------------------------------

  let celebrateTimer = 0;

  function loadCelebrated(sessionId) {
    S.celebrated = new Set();
    S.celebratedSession = sessionId;
    try {
      const raw = JSON.parse(load(KEY_CELEBRATED) || "null");
      if (raw && raw.session === sessionId && Array.isArray(raw.ids)) {
        for (const id of raw.ids) if (Number.isInteger(id)) S.celebrated.add(id);
      }
    } catch {
      // unreadable: start over
    }
  }

  function saveCelebrated() {
    const ids = Array.from(S.celebrated).slice(-50);
    save(KEY_CELEBRATED, JSON.stringify({ session: S.celebratedSession, ids }));
  }

  // Celebrates only what the hub still counts as playing now (ans.now, its 20-minute
  // window): after a while in the background, or offline, a song played long ago must not
  // fire. Mine played otherwise are recorded silently, so they never fire later. No clock
  // compare: the phone's clock can differ from the hub's.
  function checkCelebrate(ans) {
    const now = ans.now && ans.now.mine && Number.isInteger(ans.now.id) ? ans.now : null;
    let quiet = false;
    for (const r of ans.mine) {
      if (r.status !== "played" || S.celebrated.has(r.id) || (now && r.id === now.id)) continue;
      S.celebrated.add(r.id);
      quiet = true;
    }
    if (now && !S.celebrated.has(now.id)) celebrate(now);
    else if (quiet) saveCelebrated();
  }

  function celebrate(r) {
    S.celebrated.add(r.id);
    saveCelebrated();
    els.celebrateText.textContent = clean(r.title + " · " + r.artist);
    els.celebrate.hidden = false;
    // Restart the animation when a second one comes in while the banner shows.
    els.celebrate.classList.remove("pop");
    void els.celebrate.offsetWidth;
    els.celebrate.classList.add("pop");
    if (typeof navigator.vibrate === "function") {
      try {
        navigator.vibrate([180, 90, 180, 90, 360]);
      } catch {
        // some browsers refuse without a recent tap
      }
    }
    clearTimeout(celebrateTimer);
    celebrateTimer = setTimeout(hideCelebration, CELEBRATE_MS);
    renderBanners();
  }

  function hideCelebration() {
    clearTimeout(celebrateTimer);
    els.celebrate.hidden = true;
    renderBanners();
  }

  // ------------------------------------------------------------------------------------
  // Search
  // ------------------------------------------------------------------------------------

  let searchTimer = 0;
  let againTimer = 0;
  let searchCtl = null;
  let resultCards = []; // { track, action } per result card, to redraw only the buttons
  let actionSig = "";

  function setSearchStatus(text, busy, error) {
    els.searchStatus.textContent = clean(text);
    els.searchStatus.classList.toggle("is-busy", !!busy);
    els.searchStatus.classList.toggle("is-error", !!error);
  }

  async function search(q, again) {
    clearTimeout(againTimer);
    if (searchCtl) searchCtl.abort();
    searchCtl = null;
    if (chars(q) < SEARCH_MIN_CHARS) {
      S.query = "";
      S.results = [];
      renderResults();
      setSearchStatus(
        q ? "Type at least " + SEARCH_MIN_CHARS + " letters." : "Find a song: type an artist or a title.",
        false,
        false,
      );
      return;
    }
    const ctl = new AbortController();
    searchCtl = ctl;
    if (!again) setSearchStatus("Searching…", true, false);
    try {
      const ans = await api("GET", "/api/search?q=" + encodeURIComponent(q), undefined, ctl.signal);
      if (searchCtl !== ctl) return;
      searchCtl = null;
      S.query = q;
      S.results = Array.isArray(ans.tracks) ? ans.tracks : [];
      renderResults();
      if (ans.pending && !again) {
        // Some providers are still answering: ask once more for their results.
        setSearchStatus(S.results.length ? "Looking for more…" : "Searching…", true, false);
        againTimer = setTimeout(() => search(q, true), PENDING_AGAIN_MS);
      } else if (!S.results.length) {
        setSearchStatus("Nothing found for “" + q + "”.", false, false);
      } else {
        setSearchStatus("", false, false);
      }
    } catch (err) {
      if (isAbort(err) || searchCtl !== ctl) return;
      searchCtl = null;
      if (err.code === "not_joined") return;
      setSearchStatus(errorText(err), false, true);
    }
  }

  function renderResults() {
    clear(els.results);
    resultCards = [];
    for (const t of S.results) {
      if (!t || typeof t !== "object" || !isText(t.ref)) continue;
      const li = el("li", "card track");
      li.appendChild(cover(t.art));
      li.appendChild(trackBody(t, { length: true, source: true }));
      const action = el("div", "track-action");
      li.appendChild(action);
      resultCards.push({ track: t, action });
      els.results.appendChild(li);
    }
    refreshResultActions(true);
  }

  // Redraws the result buttons when what they show changed (votes, busy, paused).
  function refreshResultActions(force) {
    const sig = [
      requestsOpen(),
      isBlocked(),
      Array.from(S.voted.entries()).join(";"),
      Array.from(S.mine).join(";"),
      Array.from(S.busy).join(";"),
    ].join("|");
    if (!force && sig === actionSig) return;
    actionSig = sig;
    for (const card of resultCards) {
      clear(card.action);
      card.action.appendChild(resultButton(card.track));
    }
  }

  function resultButton(t) {
    const id = Number.isInteger(t.request_id) ? t.request_id : null;
    if (id !== null && t.request_status === "queued") return voteControl(id, t.votes, t.title);
    if (id !== null && t.request_status === "played") return stateButton("Played", "btn-played");
    if (id !== null && t.request_status === "declined") {
      return stateButton("Not tonight", "btn-declined");
    }
    const button = el("button", "btn btn-primary btn-request", "Request");
    button.type = "button";
    button.setAttribute("aria-label", "Request " + t.title + " by " + t.artist);
    button.disabled = !requestsOpen() || S.busy.has("req:" + t.ref);
    button.addEventListener("click", () => startRequest(t));
    return button;
  }

  // A result whose request is gone: it shows Request again.
  function forgetRequest(t) {
    t.request_id = null;
    t.request_status = null;
    t.votes = 0;
  }

  // Updates the results that show request r (or the track ref just requested).
  function patchResults(r, ref) {
    let changed = false;
    for (const card of resultCards) {
      const t = card.track;
      if (t.request_id === r.id || (ref && t.ref === ref)) {
        t.request_id = r.id;
        t.request_status = r.status;
        t.votes = r.votes;
        changed = true;
      }
    }
    return changed;
  }

  // ------------------------------------------------------------------------------------
  // Request, vote, withdraw
  // ------------------------------------------------------------------------------------

  let sheetTrack = null;

  function startRequest(t) {
    const blocker = requestBlocker();
    if (blocker) {
      toast(blocker, "error");
      return;
    }
    if (!S.state.allow_messages) {
      sendRequest(t, null);
      return;
    }
    sheetTrack = t;
    clear(els.requestTrack);
    els.requestTrack.appendChild(cover(t.art));
    els.requestTrack.appendChild(trackBody(t, {}));
    const max = isNum(S.state.max_message_chars) ? S.state.max_message_chars : 80;
    els.requestMessage.maxLength = max;
    els.requestMessage.value = "";
    updateCounter();
    hideError(els.requestError);
    els.requestSend.disabled = false;
    openSheet(els.requestSheet);
  }

  function updateCounter() {
    const max = els.requestMessage.maxLength;
    const used = chars(els.requestMessage.value);
    els.requestCounter.textContent = used + "/" + max;
    els.requestCounter.classList.toggle("is-full", used >= max);
  }

  async function sendRequest(t, message) {
    const key = "req:" + t.ref;
    if (S.busy.has(key)) return;
    S.busy.add(key);
    S.writes++;
    els.requestSend.disabled = true;
    refreshResultActions(false);
    try {
      const ans = await api("POST", "/api/requests", { ref: t.ref, message });
      closeSheet(els.requestSheet);
      const r = ans.request;
      S.voted.set(r.id, true);
      if (r.mine) S.mine.add(r.id);
      patchResults(r, t.ref);
      applyState(ans.state);
      if (ans.merged) toast("Added your vote");
      else if (isNum(r.position)) toast("Requested! You're #" + r.position + " in the queue");
      else toast("Requested!");
      showTab("queue");
      window.scrollTo(0, 0);
    } catch (err) {
      if (isAbort(err)) return;
      if (err.code === "cooldown" && isNum(err.retryAfter) && err.retryAfter > 0) {
        S.cooldownUntil = Date.now() + err.retryAfter * 1000;
        renderLimits();
      }
      if (err.code === "not_joined") return;
      if (sheetOpen(els.requestSheet)) showError(els.requestError, errorText(err));
      else report(err);
    } finally {
      S.busy.delete(key);
      S.writes++;
      els.requestSend.disabled = false;
      refreshResultActions(true);
      pollNow();
    }
  }

  async function vote(id, on) {
    const key = "vote:" + id;
    if (S.busy.has(key) || !Number.isInteger(id)) return;
    S.busy.add(key);
    S.writes++;
    redrawButtons();
    try {
      const r = await api("POST", "/api/requests/" + id + "/vote", { on });
      S.voted.set(r.id, !!r.voted);
      patchResults(r, null);
      patchQueue(r);
    } catch (err) {
      if (isAbort(err)) return;
      if (err.code === "not_found") {
        // Withdrawn or removed meanwhile: the song can be requested again.
        for (const card of resultCards) if (card.track.request_id === id) forgetRequest(card.track);
      }
      report(err);
    } finally {
      S.busy.delete(key);
      S.writes++;
      redrawButtons();
      pollNow();
    }
  }

  // Puts a request's fresh copy in the last queue answer, so the redraw shows it at once.
  function patchQueue(r) {
    const ans = S.queue;
    if (!ans) return;
    for (const list of [ans.queue, ans.mine]) {
      const i = list.findIndex((x) => x.id === r.id);
      if (i >= 0) list[i] = Object.assign({}, list[i], { votes: r.votes, voted: r.voted });
    }
  }

  let withdrawTimer = 0;

  function withdrawTap(id) {
    if (S.confirmWithdraw !== id) {
      // First tap arms the button; a second one within a few seconds withdraws.
      S.confirmWithdraw = id;
      clearTimeout(withdrawTimer);
      withdrawTimer = setTimeout(() => {
        S.confirmWithdraw = null;
        renderQueue(true);
      }, WITHDRAW_CONFIRM_MS);
      renderQueue(true);
      return;
    }
    clearTimeout(withdrawTimer);
    S.confirmWithdraw = null;
    withdraw(id);
  }

  async function withdraw(id) {
    const key = "withdraw:" + id;
    if (S.busy.has(key) || !Number.isInteger(id)) return;
    S.busy.add(key);
    S.writes++;
    renderQueue(true);
    try {
      await api("DELETE", "/api/requests/" + id);
      S.mine.delete(id);
      S.voted.delete(id);
      // Others' votes keep it queued; without them it is gone and can be requested again.
      for (const card of resultCards) {
        const t = card.track;
        if (t.request_id !== id) continue;
        t.votes = Math.max(0, (isNum(t.votes) ? t.votes : 1) - 1);
        if (t.votes === 0) forgetRequest(t);
      }
      toast("Request withdrawn");
    } catch (err) {
      if (!isAbort(err)) report(err);
    } finally {
      S.busy.delete(key);
      S.writes++;
      redrawButtons();
      pollNow();
    }
  }

  function redrawButtons() {
    refreshResultActions(true);
    renderQueue(true);
  }

  // ------------------------------------------------------------------------------------
  // Queue, my requests, tonight
  // ------------------------------------------------------------------------------------

  let pollTimer = 0;
  let polling = false;
  let pollQueued = false;

  function schedulePoll(delay) {
    clearTimeout(pollTimer);
    if (!S.joined || document.visibilityState === "hidden") return;
    pollTimer = setTimeout(pollNow, delay);
  }

  async function pollNow() {
    clearTimeout(pollTimer);
    if (!S.joined) return;
    if (polling) {
      pollQueued = true;
      return;
    }
    polling = true;
    const writes = S.writes;
    let delay = POLL_MS + Math.floor(Math.random() * POLL_JITTER_MS);
    try {
      const ans = await api("GET", "/api/queue");
      // A write ran meanwhile: this answer may predate it, so ask again.
      if (writes !== S.writes) pollQueued = true;
      else applyQueue(ans);
    } catch (err) {
      if (err && err.status === 429 && isNum(err.retryAfter) && err.retryAfter > 0) {
        delay = Math.max(delay, err.retryAfter * 1000);
      }
      // A network error: the offline banner is up, and polling goes on.
    } finally {
      polling = false;
      if (pollQueued && S.joined) {
        pollQueued = false;
        pollNow();
      } else {
        schedulePoll(delay);
      }
    }
  }

  function applyQueue(ans) {
    if (!ans || !Array.isArray(ans.queue) || !Array.isArray(ans.mine)) return;
    if (!Array.isArray(ans.played)) ans.played = [];
    // First: a new party resets what the page remembers of the old one.
    applyState(ans.state);
    if (!S.joined) return;
    S.voted.clear();
    S.mine.clear();
    const known = new Map(); // request id -> request
    const byRef = new Map(); // track ref (an opaque handle) -> request; queued ones first
    for (const r of ans.queue.concat(ans.mine, ans.played, ans.now ? [ans.now] : [])) {
      if (r.voted) S.voted.set(r.id, true);
      if (r.mine) S.mine.add(r.id);
      if (!known.has(r.id)) known.set(r.id, r);
      if (isText(r.ref) && !byRef.has(r.ref)) byRef.set(r.ref, r);
    }
    S.queue = ans;
    const queueComplete = ans.queue.length < QUEUE_SHOWN_MAX;
    // The results show the same requests: keep their votes and status in step. A result
    // searched before someone requested it picks the request up by its ref (a +1, not a
    // Request that costs a slot); one whose queued request is gone can be requested again.
    let changed = false;
    for (const card of resultCards) {
      const t = card.track;
      const id = Number.isInteger(t.request_id) ? t.request_id : null;
      const r = (id !== null && known.get(id)) || byRef.get(t.ref) || null;
      if (r) {
        if (r.id !== id || r.votes !== t.votes || r.status !== t.request_status) {
          t.request_id = r.id;
          t.request_status = r.status;
          t.votes = r.votes;
          changed = true;
        }
      } else if (id !== null && t.request_status === "queued" && queueComplete) {
        forgetRequest(t);
        changed = true;
      }
    }
    refreshResultActions(changed);
    checkCelebrate(ans);
    renderQueue(false);
    renderBanners();
  }

  function renderQueue(force) {
    const ans = S.queue;
    if (!ans) return;
    const sig = JSON.stringify([ans.queue, ans.mine, ans.played, ans.now, isBlocked()]);
    if (!force && sig === S.queueSig) return;
    S.queueSig = sig;

    renderNow(ans.now);

    clear(els.queueList);
    for (const r of ans.queue) els.queueList.appendChild(queueItem(r));
    els.queueEmpty.hidden = ans.queue.length > 0;
    els.queueCount.textContent = ans.queue.length ? String(ans.queue.length) : "";

    clear(els.mineList);
    for (const r of ans.mine) els.mineList.appendChild(mineItem(r));
    els.mineSection.hidden = ans.mine.length === 0;

    clear(els.playedList);
    for (const r of ans.played) els.playedList.appendChild(playedItem(r));
    els.playedEmpty.hidden = ans.played.length > 0;
  }

  function renderNow(now) {
    clear(els.nowBody);
    els.nowCard.hidden = !now;
    if (!now) return;
    els.nowCard.classList.toggle("is-mine", !!now.mine);
    els.nowBody.appendChild(cover(now.art));
    const body = trackBody(now, {});
    const who = byline(now);
    if (who) body.appendChild(el("p", "who", who));
    els.nowBody.appendChild(body);
  }

  function queueItem(r) {
    const li = el("li", "card req" + (r.mine ? " is-mine" : "") + (r.pinned ? " is-pinned" : ""));
    const art = cover(r.art);
    const pos = el("span", "pos", isNum(r.position) ? String(r.position) : "·");
    pos.setAttribute("aria-label", isNum(r.position) ? "Number " + r.position : "In the queue");
    art.appendChild(pos);
    li.appendChild(art);

    const body = trackBody(r, {});
    const tags = el("div", "tags");
    if (r.pinned) tags.appendChild(el("span", "tag tag-next", "Next"));
    if (r.mine) tags.appendChild(el("span", "tag tag-mine", "Yours"));
    if (tags.firstChild) body.insertBefore(tags, body.firstChild);
    const who = requesters(r);
    if (who) body.appendChild(el("p", "who", "Requested by " + who));
    if (isText(r.message)) body.appendChild(el("p", "msg", "“" + r.message + "”"));
    li.appendChild(body);

    const action = el("div", "track-action");
    action.appendChild(voteControl(r.id, r.votes, r.title));
    if (r.mine) action.appendChild(withdrawButton(r));
    li.appendChild(action);
    return li;
  }

  function withdrawButton(r) {
    const armed = S.confirmWithdraw === r.id;
    const button = el("button", "btn btn-small btn-withdraw" + (armed ? " armed" : ""));
    button.type = "button";
    button.textContent = armed ? "Sure?" : "Withdraw";
    button.setAttribute(
      "aria-label",
      armed ? "Tap again to withdraw " + r.title : "Withdraw your request for " + r.title,
    );
    button.disabled = S.busy.has("withdraw:" + r.id) || isBlocked();
    button.addEventListener("click", () => withdrawTap(r.id));
    return button;
  }

  function mineItem(r) {
    const li = el("li", "card mine-item status-" + statusClass(r.status));
    li.appendChild(cover(r.art));
    const body = trackBody(r, {});
    let status = "";
    if (r.status === "queued") {
      status = isNum(r.position) ? "#" + r.position + " in the queue" : "In the queue";
      status += " · " + plural(isNum(r.votes) ? r.votes : 1, "vote", "votes");
    } else if (r.status === "played") {
      status = "Played" + (isNum(r.played_at) ? " at " + fmtClock(r.played_at) : "");
    } else if (r.status === "declined") {
      status = "Not tonight";
    }
    if (status) body.appendChild(el("p", "status-line", status));
    if (r.status === "declined" && isText(r.dj_note)) {
      body.appendChild(el("p", "dj-note", "DJ: " + r.dj_note));
    }
    if (isText(r.message)) body.appendChild(el("p", "msg", "“" + r.message + "”"));
    li.appendChild(body);
    return li;
  }

  function playedItem(r) {
    const li = el("li", "card played-item" + (r.mine ? " is-mine" : ""));
    li.appendChild(cover(r.art));
    const body = trackBody(r, {});
    const who = byline(r);
    if (who) body.appendChild(el("p", "who", who));
    li.appendChild(body);
    const time = el("p", "played-time", fmtClock(r.played_at));
    li.appendChild(time);
    return li;
  }

  function statusClass(status) {
    return status === "queued" || status === "played" || status === "declined" ? status : "other";
  }

  // ------------------------------------------------------------------------------------
  // Wiring
  // ------------------------------------------------------------------------------------

  els.joinForm.addEventListener("submit", join);
  els.meButton.addEventListener("click", openRename);
  els.nameForm.addEventListener("submit", rename);
  els.nameCancel.addEventListener("click", () => closeSheet(els.nameSheet));
  els.requestCancel.addEventListener("click", () => closeSheet(els.requestSheet));
  els.requestMessage.addEventListener("input", updateCounter);
  els.requestForm.addEventListener("submit", (event) => {
    event.preventDefault();
    if (!sheetTrack || els.requestSend.disabled) return;
    hideError(els.requestError);
    const text = els.requestMessage.value.trim();
    sendRequest(sheetTrack, text ? text : null);
  });
  els.celebrateClose.addEventListener("click", hideCelebration);

  // A tap on the dimmed backdrop closes a sheet (the dialog itself is the backdrop's target;
  // its content fills it, so a tap inside never lands on it).
  for (const dialog of [els.requestSheet, els.nameSheet]) {
    dialog.addEventListener("click", (event) => {
      if (event.target === dialog) closeSheet(dialog);
    });
  }

  for (const key of TAB_ORDER) {
    els.tabs[key].addEventListener("click", () => {
      showTab(key);
      if (key !== "search") pollNow();
    });
  }
  els.tablist.addEventListener("keydown", (event) => {
    if (event.key !== "ArrowLeft" && event.key !== "ArrowRight") return;
    const step = event.key === "ArrowRight" ? 1 : TAB_ORDER.length - 1;
    const next = TAB_ORDER[(TAB_ORDER.indexOf(S.tab) + step) % TAB_ORDER.length];
    showTab(next);
    els.tabs[next].focus();
    event.preventDefault();
  });

  els.searchInput.addEventListener("input", () => {
    clearTimeout(searchTimer);
    clearTimeout(againTimer);
    const q = els.searchInput.value.trim();
    searchTimer = setTimeout(() => search(q, false), SEARCH_DEBOUNCE_MS);
  });
  els.searchForm.addEventListener("submit", (event) => {
    event.preventDefault();
    clearTimeout(searchTimer);
    els.searchInput.blur(); // closes the phone's keyboard so the results show
    search(els.searchInput.value.trim(), false);
  });

  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible") pollNow();
    else clearTimeout(pollTimer);
  });
  window.addEventListener("online", () => pollNow());
  window.addEventListener("pageshow", (event) => {
    if (event.persisted) pollNow();
  });

  setInterval(() => {
    if (S.joined && S.cooldownUntil) renderLimits();
  }, 1000);

  async function boot() {
    S.code = readCode();
    if (!els.joinName.value) els.joinName.value = load(KEY_NAME) || "";
    try {
      const st = await api("GET", "/api/state");
      if (st.me) enterApp(st);
      else applyState(st); // shows the join screen
    } catch (err) {
      if (err && err.status === 401) return; // onNotJoined showed the join screen
      els.loadingText.textContent = errorText(err);
      setTimeout(boot, 4000);
    }
  }

  boot();
})();
