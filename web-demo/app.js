(() => {
  const state = {
    catalog: {},
    profiles: {},
    activeCohort: "power_user",
    region: "US",
    lastAction: "Ready.",
  };

  const els = {
    rows: document.getElementById("rows-container"),
    banner: document.getElementById("status-banner"),
    regionSelect: document.getElementById("region-select"),
    segButtons: Array.from(document.querySelectorAll(".seg-btn")),
    refreshBtn: document.getElementById("refresh-btn"),
    deleteBtn: document.getElementById("delete-btn"),
    inspectorToggle: document.getElementById("inspector-toggle"),
    inspectorClose: document.getElementById("inspector-close"),
    inspector: document.getElementById("inspector-drawer"),
    themeToggle: document.getElementById("theme-toggle"),
    actionLog: document.getElementById("action-log"),
    mCacheStatus: document.getElementById("m-cache-status"),
    mLatencyMs: document.getElementById("m-latency-ms"),
    mFallbackUsed: document.getElementById("m-fallback-used"),
    mTier: document.getElementById("m-tier"),
    mModelVersion: document.getElementById("m-model-version"),
    mFeatureVersion: document.getElementById("m-feature-version"),
    mSuppressed: document.getElementById("m-suppressed"),
    mFallbackReason: document.getElementById("m-fallback-reason"),
    mProfileId: document.getElementById("m-profile-id"),
    mMaturity: document.getElementById("m-maturity"),
    mRequestId: document.getElementById("m-request-id"),
  };

  function applyTheme(theme) {
    document.documentElement.setAttribute("data-theme", theme);
    els.themeToggle.textContent = theme === "dark" ? "Light" : "Dark";
    try {
      localStorage.setItem("recslate-theme", theme);
    } catch (_) {
      // Ignore storage errors in restricted browsing contexts.
    }
  }

  function initTheme() {
    let saved = "light";
    try {
      saved = localStorage.getItem("recslate-theme") || "light";
    } catch (_) {
      saved = "light";
    }
    applyTheme(saved === "dark" ? "dark" : "light");
  }

  function activeProfile() {
    return (
      state.profiles[state.activeCohort] || {
        profile_id: "prof-000001",
        cohort: state.activeCohort,
        region: state.region,
        max_maturity_rating: state.activeCohort === "kids" ? "PG" : "TV-MA",
      }
    );
  }

  function setInspectorOpen(open) {
    els.inspector.classList.toggle("hidden", !open);
    els.inspectorToggle.setAttribute("aria-expanded", String(open));
  }

  function updateBanner(metadata) {
    const reason = metadata.fallback_reason;
    if (reason === "deleted_profile") {
      els.banner.className = "banner deleted";
      els.banner.textContent =
        "This profile has been deleted and fenced (T5). Personalized history is purged and cache is bypassed — showing non-personalized safe rails.";
      return;
    }
    if (metadata.fallback) {
      const label = reason ? reason.replace(/_/g, " ") : "fallback";
      els.banner.className = "banner";
      els.banner.textContent = `Running in fallback mode (${metadata.degradation_tier || "T0"} · ${label}). Policy filters remain enforced.`;
      return;
    }
    els.banner.className = "banner hidden";
    els.banner.textContent = "";
  }

  function updateInspector(headers, metadata, profile) {
    els.mCacheStatus.textContent = headers.get("X-Cache-Status") || metadata.cache_status || "—";
    els.mLatencyMs.textContent = `${headers.get("X-Latency-Ms") || metadata.latency_ms} ms`;
    els.mFallbackUsed.textContent = headers.get("X-Fallback-Used") || String(Boolean(metadata.fallback));
    els.mTier.textContent = metadata.degradation_tier || "T0";
    els.mModelVersion.textContent = headers.get("X-Model-Version") || metadata.model_version || "—";
    els.mFeatureVersion.textContent = headers.get("X-Feature-Version") || metadata.feature_version || "—";
    els.mSuppressed.textContent = String(metadata.suppressed_duplicates ?? 0);
    els.mFallbackReason.textContent = metadata.fallback_reason || "none";
    els.mProfileId.textContent = profile.profile_id;
    els.mMaturity.textContent =
      profile.cohort === "kids" ? `${profile.max_maturity_rating} (kids cap ≤ PG)` : profile.max_maturity_rating;
    els.mRequestId.textContent = metadata.request_id || "—";
    els.actionLog.textContent = state.lastAction;
  }

  function makeEventId() {
    if (window.crypto && typeof window.crypto.randomUUID === "function") {
      return `evt-ui-${window.crypto.randomUUID()}`;
    }
    return `evt-ui-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;
  }

  async function sendViewingEvent(titleId, eventType, extra = {}) {
    const profile = activeProfile();
    const nowIso = new Date().toISOString();
    const payload = {
      event_id: makeEventId(),
      event_type: eventType,
      event_time: nowIso,
      ingest_time: nowIso,
      profile_id: profile.profile_id,
      title_id: titleId,
      region: state.region,
      maturity_rating: profile.max_maturity_rating,
      device_type: "web",
      ...extra,
    };

    const resp = await fetch("/v1/events", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const body = await resp.json();
    const titleName = (state.catalog[titleId] && state.catalog[titleId].name) || titleId;
    state.lastAction = `${eventType} on "${titleName}" → ${body.status}${body.reason ? ` (${body.reason})` : ""}`;
    await loadHomepage();
  }

  async function deleteActiveProfile() {
    const profile = activeProfile();
    const resp = await fetch(`/v1/profiles/${encodeURIComponent(profile.profile_id)}/delete`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ jurisdiction: "GDPR", reason: "demo_ui_request" }),
    });
    const audit = await resp.json();
    state.lastAction = `Deleted ${profile.profile_id} → online:${audit.online_status}, offline:${audit.offline_status}`;
    setInspectorOpen(true);
    await loadHomepage();
  }

  function renderRows(rows) {
    els.rows.innerHTML = "";
    if (!rows || rows.length === 0) {
      const p = document.createElement("p");
      p.className = "empty-state";
      p.textContent = "No eligible titles available for this profile and region.";
      els.rows.appendChild(p);
      return;
    }

    for (const row of rows) {
      const section = document.createElement("section");
      const header = document.createElement("div");
      header.className = "row-header";

      const h2 = document.createElement("h2");
      h2.className = "row-title";
      h2.textContent = row.title;

      const meta = document.createElement("span");
      meta.className = "row-meta";
      meta.textContent = `${row.row_type || "row"} · ${row.title_ids.length}`;

      header.appendChild(h2);
      header.appendChild(meta);
      section.appendChild(header);

      const rail = document.createElement("div");
      rail.className = "rail";

      for (const tid of row.title_ids) {
        const info = state.catalog[tid] || {
          name: tid,
          genres: [],
          maturity_rating: "—",
          is_cold_start_title: false,
        };

        const card = document.createElement("article");
        card.className = "card";

        const body = document.createElement("div");
        const top = document.createElement("div");
        top.className = "card-top";

        const matPill = document.createElement("span");
        matPill.className = "pill";
        matPill.textContent = info.maturity_rating;
        top.appendChild(matPill);

        if (info.is_cold_start_title) {
          const newPill = document.createElement("span");
          newPill.className = "pill pill-new";
          newPill.textContent = "New";
          top.appendChild(newPill);
        }

        const titleEl = document.createElement("h3");
        titleEl.className = "card-title";
        titleEl.textContent = info.name;

        const genreEl = document.createElement("p");
        genreEl.className = "card-genres";
        genreEl.textContent = (info.genres || []).join(" · ");

        body.appendChild(top);
        body.appendChild(titleEl);
        body.appendChild(genreEl);

        const actions = document.createElement("div");
        actions.className = "card-actions";

        const playBtn = document.createElement("button");
        playBtn.type = "button";
        playBtn.className = "card-btn";
        playBtn.textContent = "Play";
        playBtn.addEventListener("click", () =>
          sendViewingEvent(tid, "play", { completion_ratio: 0.25 })
        );

        const completeBtn = document.createElement("button");
        completeBtn.type = "button";
        completeBtn.className = "card-btn";
        completeBtn.textContent = "Complete";
        completeBtn.addEventListener("click", () =>
          sendViewingEvent(tid, "completion", { completion_ratio: 1.0 })
        );

        const rateBtn = document.createElement("button");
        rateBtn.type = "button";
        rateBtn.className = "card-btn";
        rateBtn.textContent = "Rate 5★";
        rateBtn.addEventListener("click", () =>
          sendViewingEvent(tid, "rating", { rating_value: 5 })
        );

        actions.appendChild(playBtn);
        actions.appendChild(completeBtn);
        actions.appendChild(rateBtn);

        card.appendChild(body);
        card.appendChild(actions);
        rail.appendChild(card);
      }

      section.appendChild(rail);
      els.rows.appendChild(section);
    }
  }

  async function loadHomepage() {
    const profile = activeProfile();
    const url = `/v1/homepage?profile_id=${encodeURIComponent(profile.profile_id)}&region=${encodeURIComponent(state.region)}`;
    const resp = await fetch(url);
    const data = await resp.json();
    updateBanner(data.metadata || {});
    updateInspector(resp.headers, data.metadata || {}, profile);
    renderRows(data.rows || []);
  }

  async function bootstrap() {
    initTheme();
    const [catalogResp, profilesResp] = await Promise.all([
      fetch("/v1/catalog"),
      fetch("/v1/profiles"),
    ]);
    const catalogData = await catalogResp.json();
    const profilesData = await profilesResp.json();
    state.catalog = catalogData.titles || {};
    for (const prof of profilesData.profiles || []) {
      state.profiles[prof.cohort] = prof;
    }
    const current = activeProfile();
    state.region = current.region || "US";
    els.regionSelect.value = state.region;
    await loadHomepage();
  }

  els.segButtons.forEach((btn) => {
    btn.addEventListener("click", async () => {
      els.segButtons.forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      state.activeCohort = btn.dataset.cohort || "power_user";
      const prof = activeProfile();
      state.region = prof.region || state.region;
      els.regionSelect.value = state.region;
      state.lastAction = `Switched to ${btn.textContent} (${prof.profile_id})`;
      await loadHomepage();
    });
  });

  els.regionSelect.addEventListener("change", async () => {
    state.region = els.regionSelect.value;
    state.lastAction = `Region override → ${state.region}`;
    await loadHomepage();
  });

  els.refreshBtn.addEventListener("click", async () => {
    state.lastAction = "Manual refresh requested.";
    await loadHomepage();
  });

  els.deleteBtn.addEventListener("click", () => {
    deleteActiveProfile().catch((err) => {
      state.lastAction = `Delete failed: ${err}`;
      els.actionLog.textContent = state.lastAction;
    });
  });

  els.inspectorToggle.addEventListener("click", () => {
    setInspectorOpen(els.inspector.classList.contains("hidden"));
  });

  els.inspectorClose.addEventListener("click", () => setInspectorOpen(false));

  els.themeToggle.addEventListener("click", () => {
    const next = document.documentElement.getAttribute("data-theme") === "dark" ? "light" : "dark";
    applyTheme(next);
  });

  bootstrap().catch((err) => {
    els.rows.innerHTML = `<p class="empty-state">Failed to load demo: ${err}</p>`;
  });
})();
