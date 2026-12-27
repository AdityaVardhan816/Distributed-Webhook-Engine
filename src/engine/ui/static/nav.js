export function mountChrome(activePath) {
  const grid = document.createElement("div");
  grid.className = "blueprint-grid";
  document.body.prepend(grid);

  const nav = document.createElement("header");
  nav.className = "topbar";
  nav.innerHTML = `
    <div class="topbar-inner">
      <a href="/" class="brand">
        <span class="brand-mark">DW</span>
        <span>Webhook Engine</span>
      </a>
      <nav class="nav-links" id="navLinks" aria-label="Primary Navigation">
        <div class="nav-glider" id="navGlider"></div>
        <a href="/" class="${activePath === "/" ? "active" : ""}" data-scramble>Overview</a>
        <a href="/playground" class="${activePath === "/playground" ? "active" : ""}" data-scramble>Playground</a>
        <a href="/telemetry" class="${activePath === "/telemetry" ? "active" : ""}" data-scramble>Telemetry</a>
        <a href="/benchmarks" class="${activePath === "/benchmarks" ? "active" : ""}" data-scramble>Benchmarks</a>
      </nav>
      <div class="nav-right">
        <a href="/docs" class="nav-doc-link">[ api docs ]</a>
        <a href="/playground" class="btn btn-primary magnetic" style="padding:7px 15px;font-size:12.5px">Launch Simulator →</a>
      </div>
    </div>
    <div class="scroll-progress" id="scrollProgress"></div>
  `;
  document.body.prepend(nav);

  const meter = document.createElement("div");
  meter.className = "orbital-meter";
  meter.innerHTML = `
    <span>SCROLL</span>
    <div class="orbital-blocks" id="orbitalBlocks">${"<span></span>".repeat(8)}</div>
    <span id="orbitalPct">00%</span>
  `;
  document.body.appendChild(meter);

  const toast = document.createElement("div");
  toast.id = "globalToast";
  toast.className = "toast";
  document.body.appendChild(toast);

  initNavGlider();
  initScrollProgress();
  initMagneticButtons();
  initScrambleText();
  initTiltCards();
  initSmoothNavigation();
  observeReveals();

  window.addEventListener("pagehide", () => {
    (window.__sseList || []).forEach((s) => s.close());
  });
}

export function trackEventSource(es) {
  window.__sseList = window.__sseList || [];
  window.__sseList.push(es);
  return es;
}

/* KPR-inspired crisp character scramble hover */
export function initScrambleText() {
  const glyphs = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789#@%";
  document.querySelectorAll("[data-scramble]").forEach((el) => {
    if (el.dataset.scrBound) return;
    el.dataset.scrBound = "1";
    const original = el.textContent;
    el.addEventListener("mouseenter", () => {
      let step = 0;
      clearInterval(el._scrTimer);
      el._scrTimer = setInterval(() => {
        el.textContent = original
          .split("")
          .map((ch, idx) => (idx < step || ch === " " ? original[idx] : glyphs[Math.floor(Math.random() * glyphs.length)]))
          .join("");
        step += 0.65;
        if (step >= original.length) {
          el.textContent = original;
          clearInterval(el._scrTimer);
        }
      }, 24);
    });
  });
}

/* Lusion / KPR 3D Specular Card Tilt */
export function initTiltCards() {
  document.querySelectorAll(".tilt-card").forEach((card) => {
    if (card.dataset.tiltBound) return;
    card.dataset.tiltBound = "1";
    card.addEventListener("mousemove", (e) => {
      const r = card.getBoundingClientRect();
      const px = (e.clientX - r.left) / r.width;
      const py = (e.clientY - r.top) / r.height;
      const rx = (0.5 - py) * 7.5;
      const ry = (px - 0.5) * 8.5;
      card.style.setProperty("--mx", `${(px * 100).toFixed(1)}%`);
      card.style.setProperty("--my", `${(py * 100).toFixed(1)}%`);
      card.style.transform = `perspective(900px) rotateX(${rx.toFixed(2)}deg) rotateY(${ry.toFixed(2)}deg) translateY(-4px)`;
    });
    card.addEventListener("mouseleave", () => {
      card.style.transform = "";
    });
  });
}

function initScrollProgress() {
  const bar = document.getElementById("scrollProgress");
  const blocks = Array.from(document.querySelectorAll("#orbitalBlocks span"));
  const pctEl = document.getElementById("orbitalPct");
  function update() {
    const maxScroll = document.documentElement.scrollHeight - window.innerHeight;
    const pct = maxScroll > 0 ? Math.min(1, Math.max(0, window.scrollY / maxScroll)) : 0;
    if (bar) bar.style.transform = `scaleX(${pct})`;
    const lit = Math.round(pct * blocks.length);
    blocks.forEach((b, i) => b.classList.toggle("on", i < lit));
    if (pctEl) pctEl.textContent = `${String(Math.round(pct * 100)).padStart(2, "0")}%`;
  }
  window.addEventListener("scroll", update, { passive: true });
  update();
}

export function initMagneticButtons() {
  document.querySelectorAll(".magnetic").forEach((btn) => {
    if (btn.dataset.magBound) return;
    btn.dataset.magBound = "1";
    btn.addEventListener("mousemove", (e) => {
      const r = btn.getBoundingClientRect();
      const dx = (e.clientX - (r.left + r.width / 2)) * 0.2;
      const dy = (e.clientY - (r.top + r.height / 2)) * 0.24;
      btn.style.transform = `translate3d(${dx.toFixed(1)}px, ${dy.toFixed(1)}px, 0)`;
    });
    btn.addEventListener("mouseleave", () => {
      btn.style.transform = "";
    });
  });
}

function initNavGlider() {
  const container = document.getElementById("navLinks");
  const glider = document.getElementById("navGlider");
  if (!container || !glider) return;

  const links = Array.from(container.querySelectorAll("a"));
  const active = links.find((a) => a.classList.contains("active")) || links[0];

  function moveGlider(target) {
    if (!target) return;
    const cRect = container.getBoundingClientRect();
    const tRect = target.getBoundingClientRect();
    glider.style.width = `${tRect.width}px`;
    glider.style.transform = `translateX(${tRect.left - cRect.left}px)`;
  }

  requestAnimationFrame(() => moveGlider(active));
  window.addEventListener("resize", () => moveGlider(active));

  links.forEach((link) => link.addEventListener("mouseenter", () => moveGlider(link)));
  container.addEventListener("mouseleave", () => moveGlider(active));
}

function initSmoothNavigation() {
  document.querySelectorAll("a[href^='/']").forEach((a) => {
    a.addEventListener("click", (e) => {
      const href = a.getAttribute("href");
      if (!href || href === window.location.pathname || href === "/docs" || e.metaKey || e.ctrlKey) return;
      e.preventDefault();
      (window.__sseList || []).forEach((s) => s.close());
      document.body.classList.add("page-leaving");
      setTimeout(() => { window.location.href = href; }, 165);
    });
  });
}

export function animateCounter(el, target, suffix = "", decimals = 0, durationMs = 950) {
  if (!el) return;
  const start = performance.now();
  function frame(now) {
    const p = Math.min(1, (now - start) / durationMs);
    const eased = 1 - Math.pow(1 - p, 4);
    el.textContent = `${(target * eased).toFixed(decimals)}${suffix}`;
    if (p < 1) requestAnimationFrame(frame);
  }
  requestAnimationFrame(frame);
}

export function observeReveals() {
  const els = Array.from(document.querySelectorAll(".reveal"));
  if (!("IntersectionObserver" in window)) {
    els.forEach((el) => el.classList.add("in"));
    return;
  }
  const io = new IntersectionObserver(
    (entries) => {
      entries.forEach((entry) => {
        if (entry.isIntersecting) {
          entry.target.classList.add("in");
          io.unobserve(entry.target);
        }
      });
    },
    { threshold: 0.01 }
  );
  function checkPassed() {
    for (const el of els) {
      if (el.classList.contains("in")) continue;
      if (el.getBoundingClientRect().top < window.innerHeight * 1.08) {
        el.classList.add("in");
        io.unobserve(el);
      } else {
        io.observe(el);
      }
    }
  }
  checkPassed();
  window.addEventListener("scroll", checkPassed, { passive: true });
}

export function showToast(msg) {
  const toast = document.getElementById("globalToast");
  if (!toast) return;
  toast.textContent = msg;
  toast.classList.add("show");
  clearTimeout(toast._t);
  toast._t = setTimeout(() => toast.classList.remove("show"), 2600);
}

export function escapeHtml(str) {
  return String(str ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

export function shortId(id) {
  const s = String(id || "");
  if (s.length <= 12) return s;
  return `${s.slice(0, 6)}...${s.slice(-5)}`;
}

export function humanEventTitle(eventType) {
  const map = {
    "payment.succeeded": "Payment Confirmed",
    "invoice.finalized": "Invoice Issued",
    "order.shipped": "Order Dispatched",
    "subscription.renewed": "Subscription Renewed",
    "order.crash_recovery_test": "Crash-Recovery Rescue Test",
  };
  return map[eventType] || String(eventType || "Webhook Notification");
}

export function humanHttpVerdict(status, success) {
  if (success) return `Partner confirmed receipt (HTTP ${status} OK)`;
  if (status === 503) return "Partner temporarily overloaded (HTTP 503) — scheduled automatic retry";
  if (status === 500) return "Partner internal server error (HTTP 500) — scheduled automatic retry";
  if (status === 429) return "Partner rate-limited delivery (HTTP 429) — paused per Retry-After";
  if (status && status >= 400 && status < 500) return `Permanent error (HTTP ${status}) — moved cleanly to Failed Queue`;
  return status ? `Attempt failed (HTTP ${status})` : "Network connection dropped before partner responded";
}

export function kindBadge(kind) {
  const map = {
    "event.ingested": ["tag-blue", "SAVED TO VAULT"],
    "event.idempotent_replay": ["tag-violet", "DUPLICATE BLOCKED"],
    "delivery.succeeded": ["tag-green", "DELIVERED"],
    "delivery.retrying": ["tag-amber", "AUTO RETRYING"],
    "rate_limit.deferred": ["tag-amber", "PACED BY SHIELD"],
    "circuit.blocked": ["tag-amber", "CIRCUIT PAUSED"],
    "circuit.opened": ["tag-rose", "SHIELD ACTIVATED"],
    "circuit.closed": ["tag-green", "SHIELD RECOVERED"],
    "delivery.dead_letter": ["tag-rose", "NEEDS REPLAY"],
    "dlq.replayed": ["tag-blue", "RE-QUEUED"],
    "worker.crashed": ["tag-rose", "WORKER CRASHED"],
    "lease.reaped": ["tag-green", "CRASH RESCUED"],
  };
  const [cls, label] = map[kind] || ["tag-neutral", kind || "EVENT"];
  return `<span class="tag ${cls}">${escapeHtml(label)}</span>`;
}
