(function () {
  "use strict";
  const M = window.PartStreamModel;
  const Auth = window.PartStreamAuth;
  const $ = (id) => document.getElementById(id);
  const esc = M.escapeHtml;
  let catalog = [];
  let visibleLimit = 12;
  let cart = [];
  let recent = [];
  let recentKey = null;
  let accountId;
  let submitting = false;
  let activeOrder = null;
  let lastRendered = "";
  let trackingLive = false;
  let toastTimer;
  const storage = (kind) => {
    try {
      return window[kind];
    } catch {
      return null;
    }
  };
  const local = storage("localStorage");
  const submissions = new M.SubmissionBook(storage("sessionStorage"));
  const read = (key, fallback) => {
    try {
      return JSON.parse(local?.getItem(key) || "null") ?? fallback;
    } catch {
      return fallback;
    }
  };
  const write = (key, value) => {
    try {
      local?.setItem(key, JSON.stringify(value));
    } catch {
      /* The current page still works without persistence. */
    }
  };
  const part = (id) => catalog.find((p) => p.part_id === id);
  const partName = (id) => part(id)?.name || id || "Part details pending";
  const sellerName = (id) =>
    id
      ? String(id).replace(/^seller-(\d+)$/, "Seller $1")
      : "Not confirmed yet";
  const moneylessNote = "Availability checked after submission";

  function toast(message) {
    clearTimeout(toastTimer);
    $("toast").textContent = message;
    $("toast").hidden = false;
    toastTimer = setTimeout(() => {
      $("toast").hidden = true;
    }, 3200);
  }
  function icon(category) {
    const common =
      'fill="none" stroke="currentColor" stroke-width="3" stroke-linejoin="round" stroke-linecap="round"';
    const paths = {
      Hardware:
        '<path d="m27 17 15 15-10 10-15-15zM37 37l32 32M60 57l10-10M52 49l10-10M44 41l10-10M22 22l-7-7M15 15l-5 5"/><path d="m64 74 10-10"/>',
      Electrical:
        '<rect x="25" y="24" width="42" height="40" rx="7"/><path d="M33 24v-9m12 9v-9m12 9v-9M33 64v11m12-11v11m12-11v11M25 34H15m10 20H15m52-20h10M67 54h10M47 32l-9 15h15l-9 10"/>',
      "Filters & seals":
        '<ellipse cx="45" cy="24" rx="23" ry="11"/><path d="M22 24v40c0 14 46 14 46 0V24M29 36v25m10-23v28m12-28v28m10-30v25"/><ellipse cx="45" cy="24" rx="10" ry="4"/>',
      Mechanical:
        '<path d="m38 12 14 0 3 11 9 5 11-3 7 12-8 8v10l8 8-7 12-11-3-9 5-3 10H38l-3-10-9-5-11 3-7-12 8-8V45l-8-8 7-12 11 3 9-5z"/><circle cx="45" cy="49" r="16"/><circle cx="45" cy="49" r="6"/>',
      "Demo parts":
        '<path d="m45 12 29 17v34L45 80 16 63V29zM16 29l29 17 29-17M45 46v34M30 21l29 17"/>',
    };
    return `<svg viewBox="0 0 90 94" aria-hidden="true" ${common}>${paths[category] || paths.Mechanical}</svg>`;
  }
  function renderCatalog() {
    const query = $("catalog-search").value.trim().toLowerCase();
    const category = $("catalog-category").value;
    const visible = catalog.filter(
      (p) =>
        (category === "all" || p.category === category) &&
        `${p.name} ${p.part_id} ${p.category}`.toLowerCase().includes(query),
    );
    const page = visible.slice(0, visibleLimit);
    $("catalog-count").textContent =
      `Showing ${page.length} of ${visible.length} matching parts`;
    $("load-more-parts").hidden = visible.length <= visibleLimit;
    $("catalog-empty").hidden = visible.length > 0;
    $("product-grid").innerHTML = page
      .map(
        (p) =>
          `<article class="product-card"><div class="product-art" data-category="${esc(p.category)}"><span class="part-category">${esc(p.category)}</span>${icon(p.category)}</div><div class="product-content"><p class="part-id">${esc(p.part_id)}</p><h3>${esc(p.name)}</h3><p class="availability">${moneylessNote}</p><div class="product-bottom"><span>Matched across sellers</span><button class="add-part" type="button" data-add="${esc(p.part_id)}" aria-label="Add ${esc(p.name)} (${esc(p.part_id)}) to order">＋ Add part</button></div></div></article>`,
      )
      .join("");
  }
  async function loadCatalog() {
    $("catalog-error").hidden = true;
    $("product-grid").setAttribute("aria-busy", "true");
    try {
      const { data } = await M.requestJson(
        "/assets/catalog.json",
        {},
        undefined,
        10000,
      );
      if (
        !Array.isArray(data.parts) ||
        !data.parts.length ||
        data.parts.some(
          (p) =>
            typeof p.part_id !== "string" ||
            typeof p.name !== "string" ||
            typeof p.category !== "string",
        )
      )
        throw new Error("Invalid catalog");
      catalog = data.parts;
      const current = $("catalog-category").value;
      $("catalog-category").innerHTML =
        '<option value="all">All categories</option>' +
        [...new Set(catalog.map((p) => p.category))]
          .sort()
          .map((c) => `<option value="${esc(c)}">${esc(c)}</option>`)
          .join("");
      if ([...$("catalog-category").options].some((o) => o.value === current))
        $("catalog-category").value = current;
      renderCatalog();
      renderCart();
      if (activeOrder) {
        lastRendered = "";
        renderOrder(activeOrder);
      }
    } catch {
      $("catalog-count").textContent = "Catalog unavailable";
      $("catalog-error").hidden = false;
      $("catalog-empty").hidden = true;
    } finally {
      $("product-grid").setAttribute("aria-busy", "false");
    }
  }
  function saveCart() {
    write("partstream.cart.v1", cart);
  }
  function renderSummary() {
    $("cart-count").textContent = String(cart.length);
    $("summary-lines").textContent = String(cart.length);
    $("summary-units").textContent = String(
      cart.reduce((sum, line) => sum + (Number(line.quantity) || 0), 0),
    );
  }
  function renderCart() {
    $("cart-empty").hidden = cart.length > 0;
    $("order-form").hidden = cart.length === 0;
    $("cart-lines").innerHTML = cart
      .map(
        (line, index) =>
          `<article class="cart-line"><div class="cart-line-top"><div><h3>${esc(partName(line.part_id))}</h3><p class="part-id">${esc(line.part_id)}</p></div><button class="remove-part" type="button" data-remove="${index}" ${submitting ? "disabled" : ""} aria-label="Remove ${esc(partName(line.part_id))}">Remove</button></div><div class="line-controls"><label>Quantity<input data-index="${index}" data-field="quantity" aria-label="Quantity for ${esc(partName(line.part_id))}" type="number" min="1" max="10000" step="1" value="${esc(line.quantity)}" required ${submitting ? "disabled" : ""}></label><label>Needed by (local time)<input data-index="${index}" data-field="needed_by" aria-label="Needed by for ${esc(partName(line.part_id))}" type="datetime-local" value="${esc(line.needed_by)}" required ${submitting ? "disabled" : ""}></label></div></article>`,
      )
      .join("");
    renderSummary();
  }
  function addPart(id) {
    if (submitting) {
      toast("Please wait for the current submission to finish.");
      return;
    }
    if (!part(id)) return;
    const existing = cart.find((line) => line.part_id === id);
    if (existing)
      existing.quantity = Math.min(10000, (Number(existing.quantity) || 0) + 1);
    else
      cart.push({
        part_id: id,
        quantity: 1,
        needed_by: M.localInput(new Date(Date.now() + 7 * 86400000)),
      });
    saveCart();
    renderCart();
    toast(`${partName(id)} added to your order`);
  }
  function rememberOrder(id) {
    recent = [
      { id, at: new Date().toISOString() },
      ...recent.filter((o) => o.id !== id),
    ].slice(0, 5);
    if (recentKey) write(recentKey, recent);
    renderRecent();
  }
  function renderRecent() {
    $("recent-orders").innerHTML = recent.length
      ? "<span>Recent on this browser:</span>" +
        recent
          .map(
            (o) =>
              `<button type="button" data-track="${esc(o.id)}" title="${esc(o.id)}">${esc(o.id.slice(0, 12))}…</button>`,
          )
          .join("")
      : "";
  }
  function notice(message) {
    $("tracking-notice").textContent = message;
    $("tracking-notice").hidden = !message;
  }
  function lineMessage(line) {
    if (line.reason && M.reasons[line.reason]) return M.reasons[line.reason];
    if (
      [
        "UNKNOWN",
        "RECONCILING",
        "CANCELLATION_PENDING",
        "RECONCILIATION_REQUIRED",
      ].includes(line.status)
    )
      return "The outcome is still being checked. This does not confirm failure or cancellation.";
    if (line.status === "REPLACING")
      return "The original reservation was cancelled. We’re looking for an eligible alternative.";
    if (line.flags?.replaced)
      return "An alternative reservation was confirmed after cancellation of the original.";
    if (line.status === "UNFULFILLED")
      return "This part could not be fulfilled. No successful delivery is confirmed.";
    if (line.status === "DELIVERED")
      return "The seller has confirmed delivery of this part.";
    return "";
  }
  function renderOrder(data) {
    activeOrder = data;
    const fingerprint = JSON.stringify(data);
    if (fingerprint === lastRendered) {
      renderLiveLabel();
      return;
    }
    lastRendered = fingerprint;
    const detailsOpen = !!$("order-result").querySelector("details")?.open;
    const [title, description, tone] = M.statusInfo(data.status);
    const lines = data.lines || [];
    const reserved = lines.filter((line) => line.status === "RESERVED").length;
    const delivered = lines.filter(
      (line) => line.status === "DELIVERED",
    ).length;
    $("order-result").innerHTML =
      `<article class="order-card"><header class="order-card-header"><div><span class="order-kicker">YOUR ORDER</span><h3>${esc(title)}</h3><div class="order-id-row"><code>${esc(data.order_id)}</code><button class="copy-id" type="button" data-copy="${esc(data.order_id)}">Copy ID</button></div><p class="order-description">${esc(description)}</p></div><span class="status-badge ${tone}">${esc(data.status === "RESERVED" ? "Reserved" : title)}</span></header><div class="order-stats"><span><strong>${lines.length}</strong> part lines</span><span><strong>${reserved}</strong> reserved</span><span><strong>${delivered}</strong> delivered</span></div><div class="tracking-lines">${lines
        .map((line) => {
          const seller = line.selected_seller;
          const attention =
            line.flags?.reconciliation_required ||
            line.reason === "DELIVERED_AFTER_DEADLINE";
          const badgeTone =
            line.status === "UNFULFILLED"
              ? "failed"
              : attention
                ? "attention"
                : "";
          const message = lineMessage(line);
          const deliveryLabel =
            seller?.delivery_status === "DELIVERED"
              ? "Delivered"
              : seller?.delivery_status === "IN_TRANSIT"
                ? "Delivery in progress"
                : "Awaiting delivery update";
          return `<section class="tracking-line"><div class="tracking-line-top"><div><h4>${esc(partName(line.part_id))}</h4><p class="part-id">${esc(line.part_id || "Part ID pending")} · Quantity ${esc(line.quantity ?? "pending")}</p></div><span class="status-badge ${badgeTone}">${esc(M.lineLabels[line.status] || "In progress")}</span></div><dl class="delivery-grid"><div><dt>Assigned seller</dt><dd>${esc(sellerName(seller?.seller_id))}</dd></div><div><dt>${line.status === "DELIVERED" ? "Delivered at" : "Estimated arrival"}</dt><dd>${esc(M.dateLabel(line.status === "DELIVERED" ? seller?.delivered_at : seller?.estimated_delivery_at))}</dd></div><div><dt>Your deadline</dt><dd>${esc(M.dateLabel(line.needed_by))}</dd></div><div><dt>Delivery</dt><dd>${esc(seller ? deliveryLabel : "Waiting for a confirmed seller")}</dd></div></dl>${message ? `<p class="line-message ${attention ? "attention" : ""}">${esc(message)}</p>` : ""}</section>`;
        })
        .join(
          "",
        )}</div><footer class="order-card-footer"><span id="live-label" class="live-dot"></span><span>Last confirmed update: ${esc(M.dateLabel(data.last_updated))}</span></footer></article><details class="technical-details" ${detailsOpen ? "open" : ""}><summary>Technical details</summary><pre>${esc(JSON.stringify(data, null, 2))}</pre></details>`;
    renderLiveLabel();
  }
  function renderLiveLabel() {
    const label = $("live-label");
    if (label)
      label.textContent = activeOrder?.flags?.terminal
        ? "Order processing complete"
        : trackingLive
          ? "Checking for updates automatically"
          : "Automatic updates paused — select Track order to refresh";
  }
  const tracker = new M.Tracker({
    onAuthRequired: () => {
      clearTracking();
      void Auth.refresh().then(() => Auth.show("Sign in again to view your order.")).catch(() => notice("Sign-in is temporarily unavailable."));
    },
    onData: (data) => {
      renderOrder(data);
      $("order-result").setAttribute("aria-busy", "false");
    },
    onNotice: notice,
    onFinish: () => {
      trackingLive = false;
      $("order-result").setAttribute("aria-busy", "false");
      renderLiveLabel();
    },
  });
  async function startTracking(id, knownAccepted = false) {
    try {
      if (!(await Auth.requireLogin("Sign in to view your order."))) return;
    } catch (error) { notice(error.message); return; }
    if (!M.ORDER_ID.test(id)) {
      notice(
        "Enter a valid tracking ID using letters, numbers, dots, colons, underscores, or hyphens (up to 128 characters).",
      );
      return;
    }
    $("tracking-id").value = id;
    if (activeOrder?.order_id !== id) {
      activeOrder = null;
      lastRendered = "";
      $("order-result").innerHTML =
        '<div class="tracking-empty"><p>Looking up this order…</p><small>We’ll show confirmed seller and delivery information here.</small></div>';
    }
    trackingLive = true;
    $("order-result").setAttribute("aria-busy", "true");
    notice(
      knownAccepted
        ? "Order accepted. Loading your tracking details…"
        : "Looking up your order…",
    );
    renderLiveLabel();
    // Tracking is independent of checkout. A nonterminal order never locks submission.
    void tracker.track(id, knownAccepted);
  }
  async function submitOrder(event) {
    event.preventDefault();
    if (submitting) return;
    $("checkout-error").hidden = true;
    let body;
    try {
      body = M.validateCart(cart);
    } catch (error) {
      $("checkout-error").textContent = error.message;
      $("checkout-error").hidden = false;
      return;
    }
    try {
      if (!(await Auth.requireLogin("Sign in to submit your parts list. Your cart is saved."))) return;
    } catch (error) {
      $("checkout-error").textContent = error.message;
      $("checkout-error").hidden = false;
      return;
    }
    if (submitting) return;
    const key = submissions.get(body);
    submitting = true;
    $("submit-order").disabled = true;
    $("submit-order").textContent = "Submitting…";
    renderCart();
    try {
      // Authentication owner: server-validated session cookies are included here.
      // No client-only sign-in state or pretend authentication is used.
      const { response, data } = await M.requestJson("/api/orders", {
        method: "POST",
        headers: { "Content-Type": "application/json", "Idempotency-Key": key, ...Auth.headers() },
        body: JSON.stringify(body),
      });
      if (!response.ok) {
        if (response.status === 401) {
          await Auth.refresh();
          Auth.show("Sign in again to submit this order. Your cart is saved.");
        }
        const detail = Array.isArray(data?.detail)
          ? data.detail.map((d) => d.msg).join("; ")
          : data?.detail;
        const message =
          typeof detail === "string"
            ? detail
            : data?.message ||
              "The service could not accept this order. Check your entries and try again.";
        throw new Error(message);
      }
      if (typeof data.order_id !== "string" || !M.ORDER_ID.test(data.order_id))
        throw new Error("The service did not return a valid tracking ID.");
      submissions.accepted(body);
      rememberOrder(data.order_id);
      cart = [];
      saveCart();
      renderCart();
      startTracking(data.order_id, true);
      toast("Order accepted. Your tracking ID is ready.");
      $("tracking").scrollIntoView({
        behavior: window.matchMedia("(prefers-reduced-motion: reduce)").matches
          ? "auto"
          : "smooth",
        block: "start",
      });
      $("tracking-title").focus({ preventScroll: true });
    } catch (error) {
      $("checkout-error").textContent =
        `${error.message} If acceptance is uncertain, retry the same order here safely.`;
      $("checkout-error").hidden = false;
    } finally {
      submitting = false;
      $("submit-order").disabled = false;
      $("submit-order").innerHTML =
        'Submit order <span aria-hidden="true">↗</span>';
      renderCart();
    }
  }

  const savedCart = read("partstream.cart.v1", []);
  cart = Array.isArray(savedCart)
    ? savedCart
        .filter(
          (line) =>
            typeof line?.part_id === "string" &&
            typeof line?.needed_by === "string",
        )
        .slice(0, 100)
    : [];
  function clearTracking() {
    tracker.stop(); activeOrder = null; lastRendered = ""; trackingLive = false;
    $("tracking-id").value = "";
    $("order-result").setAttribute("aria-busy", "false");
    $("order-result").innerHTML = '<div class="tracking-empty"><p>Your order’s journey will appear here.</p><small>Track an order submitted by your account.</small></div>';
    notice("");
  }
  window.addEventListener("partstream-auth", (event) => {
    const data = event.detail;
    const nextAccount = data.enabled === false ? "legacy" : data.user?.id || null;
    if (nextAccount !== accountId) {
      accountId = nextAccount;
      clearTracking();
      recentKey = nextAccount === "legacy" ? "partstream.recent.v1" : nextAccount ? `partstream.recent.user.${nextAccount}` : null;
      const saved = recentKey ? read(recentKey, []) : [];
      recent = Array.isArray(saved) ? saved.filter((o) => M.ORDER_ID.test(o?.id || "")).slice(0, 5) : [];
      renderRecent();
    }
  });
  const authResult = new URLSearchParams(window.location.search).get("auth");
  if (authResult) {
    const url = new URL(window.location.href);
    url.searchParams.delete("auth");
    window.history.replaceState(null, "", url.pathname + url.search + url.hash);
    Auth.ready.then(() => {
      if (authResult === "success" && Auth.user) toast("You’re signed in. Review your parts list and submit when ready.");
      else Auth.show("Sign-in wasn’t completed. Please try again. Your cart is saved.");
    }).catch(() => Auth.show("Sign-in is temporarily unavailable. Your cart is saved."));
  }
  $("catalog-search").addEventListener("input", () => {
    visibleLimit = 12;
    renderCatalog();
  });
  $("catalog-category").addEventListener("change", () => {
    visibleLimit = 12;
    renderCatalog();
  });
  $("load-more-parts").addEventListener("click", () => {
    visibleLimit += 12;
    renderCatalog();
  });
  $("reset-search").addEventListener("click", () => {
    $("catalog-search").value = "";
    $("catalog-category").value = "all";
    renderCatalog();
  });
  $("reload-catalog").addEventListener("click", loadCatalog);
  $("product-grid").addEventListener("click", (event) => {
    const button = event.target.closest("[data-add]");
    if (button) addPart(button.dataset.add);
  });
  $("cart-lines").addEventListener("click", (event) => {
    const button = event.target.closest("[data-remove]");
    if (button && !submitting) {
      cart.splice(Number(button.dataset.remove), 1);
      saveCart();
      renderCart();
    }
  });
  $("cart-lines").addEventListener("input", (event) => {
    const input = event.target;
    if (!submitting && input.dataset.field && cart[input.dataset.index]) {
      cart[input.dataset.index][input.dataset.field] = input.value;
      saveCart();
      renderSummary();
    }
  });
  $("order-form").addEventListener("submit", submitOrder);
  $("tracking-form").addEventListener("submit", (event) => {
    event.preventDefault();
    const id = $("tracking-id").value.trim();
    startTracking(
      id,
      recent.some((o) => o.id === id),
    );
  });
  $("recent-orders").addEventListener("click", (event) => {
    const button = event.target.closest("[data-track]");
    if (button) startTracking(button.dataset.track, true);
  });
  $("order-result").addEventListener("click", async (event) => {
    const button = event.target.closest("[data-copy]");
    if (!button) return;
    try {
      await navigator.clipboard.writeText(button.dataset.copy);
      toast("Tracking ID copied");
    } catch {
      $("tracking-id").focus();
      $("tracking-id").select();
      toast("Tracking ID selected. Use your browser’s Copy command.");
    }
  });
  window.addEventListener("pagehide", () => tracker.stop());
  renderCart();
  renderRecent();
  void loadCatalog();
})();
