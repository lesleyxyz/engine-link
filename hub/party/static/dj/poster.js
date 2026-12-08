/*
 * Party mode: the poster (docs/party.md). Polls GET /dj/api/state every 10 s and swaps the
 * QR code and the address only when the guest link changed: a quick tunnel gets a new
 * address whenever cloudflared restarts, and a new party a new code. While there is no
 * link (the tunnel is starting): "Waiting for the tunnel…". Text goes in with textContent.
 */
"use strict";

(() => {
  const POLL_MS = 10000;

  const $ = (id) => {
    const node = document.getElementById(id);
    if (!node) throw new Error("missing #" + id);
    return node;
  };

  const els = {
    title: $("title"),
    qr: $("qr"),
    waiting: $("waiting"),
    url: $("url"),
    notice: $("notice"),
    print: $("print"),
  };

  let shownUrl; // undefined until the first answer: the first one always draws
  let qrFailed = false;
  let tries = 0;

  // A short stable hash (FNV-1a) of the guest link: the QR image's cache key.
  function hash(text) {
    let h = 0x811c9dc5;
    for (let i = 0; i < text.length; i++) {
      h ^= text.charCodeAt(i);
      h = Math.imul(h, 0x01000193) >>> 0;
    }
    return h.toString(16).padStart(8, "0");
  }

  function showUrl(url) {
    if (url === shownUrl && !qrFailed) return;
    if (url !== shownUrl) tries = 0;
    shownUrl = url;
    qrFailed = false;
    if (!url) {
      els.qr.hidden = true;
      els.qr.removeAttribute("src");
      els.waiting.textContent = "Waiting for the tunnel…";
      els.waiting.hidden = false;
      els.url.textContent = "";
      return;
    }
    els.qr.src = "/dj/api/qr.svg?v=" + hash(url) + (tries ? "&try=" + tries : "");
    // The scheme is noise on a poster; phones open the address without it.
    els.url.textContent = url.replace(/^https?:\/\//i, "");
  }

  els.qr.addEventListener("load", () => {
    els.qr.hidden = false;
    els.waiting.hidden = true;
  });
  els.qr.addEventListener("error", () => {
    if (!els.qr.getAttribute("src")) return;
    els.qr.hidden = true;
    els.waiting.textContent = "Getting the QR code…";
    els.waiting.hidden = false;
    qrFailed = true; // the next poll asks again
    tries++;
  });

  async function poll() {
    try {
      const res = await fetch("/dj/api/state", { credentials: "same-origin", cache: "no-store" });
      if (res.status === 401 || res.status === 403) {
        els.notice.textContent =
          "Not signed in: open the DJ link that hub run printed, then reload this poster.";
        els.notice.hidden = false;
        return;
      }
      if (!res.ok) return;
      const st = await res.json();
      els.notice.hidden = true;
      if (st && st.session && typeof st.session.title === "string" && st.session.title) {
        // Bidi overrides dropped, as on the DJ page.
        const title = st.session.title.replace(/[\u202A-\u202E\u2066-\u2069]/g, "");
        els.title.textContent = title;
        document.title = title + " · Request a song";
      }
      const url = st && typeof st.guest_url === "string" && /^https?:\/\//i.test(st.guest_url)
        ? st.guest_url
        : null;
      showUrl(url);
    } catch {
      // The hub restarts or is gone: keep showing what we have.
    } finally {
      setTimeout(poll, POLL_MS);
    }
  }

  els.print.addEventListener("click", () => window.print());

  poll();
})();
