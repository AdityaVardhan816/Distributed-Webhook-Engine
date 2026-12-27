export function mountChrome(activePath) {
  const backdrop = document.createElement("div");
  backdrop.className = "light-backdrop";
  document.body.prepend(backdrop);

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
        <a href="/" class="${activePath === "/" ? "active" : ""}">Overview</a>
        <a href="/playground" class="${activePath === "/playground" ? "active" : ""}">Playground</a>
        <a href="/telemetry" class="${activePath === "/telemetry" ? "active" : ""}">Telemetry</a>
        <a href="/benchmarks" class="${activePath === "/benchmarks" ? "active" : ""}">Benchmarks</a>
      </nav>
      <div class="nav-right">
        <a href="/docs" class="nav-doc-link">API Docs</a>
        <a href="/playground" class="btn btn-primary magnetic" style="padding:7px 15px;font-size:12.5px">Chaos Studio</a>
      </div>
    </div>
    <div class="scroll-progress" id="scrollProgress"></div>
  `;
  document.body.prepend(nav);

  const toast = document.createElement("div");
  toast.id = "globalToast";
  toast.className = "toast";
  document.body.appendChild(toast);

  initNavGlider();
  initScrollProgress();
  initMagneticButtons();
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

function initScrollProgress() {
  const bar = document.getElementById("scrollProgress");
  if (!bar) return;
  function update() {
    const maxScroll = document.documentElement.scrollHeight - window.innerHeight;
    const pct = maxScroll > 0 ? Math.min(1, Math.max(0, window.scrollY / maxScroll)) : 0;
    bar.style.transform = `scaleX(${pct})`;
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
      const dx = (e.clientX - (r.left + r.width / 2)) * 0.18;
      const dy = (e.clientY - (r.top + r.height / 2)) * 0.22;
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

  links.forEach((link) => {
    link.addEventListener("mouseenter", () => moveGlider(link));
  });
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
      setTimeout(() => {
        window.location.href = href;
      }, 170);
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
  const els = document.querySelectorAll(".reveal");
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
  els.forEach((el) => {
    const r = el.getBoundingClientRect();
    if (r.top < window.innerHeight * 1.05) {
      el.classList.add("in");
    } else {
      io.observe(el);
    }
  });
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

export function kindBadge(kind) {
  const map = {
    "event.ingested": ["tag-blue", "OUTBOX TX"],
    "event.idempotent_replay": ["tag-violet", "IDEMPOTENT 202"],
    "delivery.succeeded": ["tag-green", "DELIVERED 2XX"],
    "delivery.retrying": ["tag-amber", "JITTER RETRY"],
    "rate_limit.deferred": ["tag-amber", "LUA THROTTLED"],
    "circuit.blocked": ["tag-amber", "CIRCUIT OPEN"],
    "circuit.opened": ["tag-rose", "TRIPPED OPEN"],
    "circuit.closed": ["tag-green", "CIRCUIT CLOSED"],
    "delivery.dead_letter": ["tag-rose", "DEAD-LETTER"],
    "dlq.replayed": ["tag-blue", "DLQ REPLAYED"],
    "worker.crashed": ["tag-rose", "SIGKILL CRASH"],
    "lease.reaped": ["tag-green", "LEASE REAPED"],
  };
  const [cls, label] = map[kind] || ["tag-neutral", kind || "EVENT"];
  return `<span class="tag ${cls}">${escapeHtml(label)}</span>`;
}
