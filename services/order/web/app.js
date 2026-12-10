(function () {
  "use strict";
  const M = window.PartStreamModel;
  const Auth = window.PartStreamAuth;
  const $ = (id) => document.getElementById(id);
  const esc = M.escapeHtml;
  let catalog = [];
  let hasMore = false;
  let catalogGeneration = 0;
  let catalogTimer;
  const categories = new Set();
  let plan = null;
  let selectedOption = null;
  let customPolicies = {};
  let comparisonBusy = false;
  let pendingAttempt = null;
  let expiryTimer;
  let accountGeneration = 0;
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
  const session = storage("sessionStorage");
  let submissions;
  const sessionRead = (key) => {
    try { return JSON.parse(session?.getItem(key) || "null"); } catch { return null; }
  };
  const sessionWrite = (key, value) => {
    try { if (value === null) session?.removeItem(key); else session?.setItem(key, JSON.stringify(value)); } catch {}
  };
  const pendingKey = () => `partstream.confirmation.${accountId}`;
  const locked = () => submitting || comparisonBusy || !!pendingAttempt;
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
  const partName = (id) => part(id)?.name || cart.find(l => l.part_id === id)?.name || id || "Part details pending";
  const sellerName = (id) =>
    id
      ? String(id).replace(/^seller-(\d+)$/, "Seller $1")
      : "Not confirmed yet";
  const moneylessNote = "Live price and availability when you compare";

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
    $("catalog-count").textContent = `Showing ${catalog.length} matching parts${hasMore ? " · more available" : ""}`;
    $("load-more-parts").hidden = !hasMore;
    $("catalog-empty").hidden = catalog.length > 0;
    $("product-grid").innerHTML = catalog.map(p =>
      `<article class="product-card"><div class="product-art" data-category="${esc(p.category)}"><span class="part-category">${esc(p.category)}</span>${icon(p.category)}</div><div class="product-content"><p class="part-id">${esc(p.part_id)}</p><h3>${esc(p.name)}</h3><p>${esc(p.description || "")}</p><p class="availability">${moneylessNote}</p><div class="product-bottom"><span>Compare suppliers</span><button class="add-part" type="button" data-add="${esc(p.part_id)}" aria-label="Add ${esc(p.name)} (${esc(p.part_id)}) to list">＋ Add part</button></div></div></article>`).join("");
  }
  async function loadCatalog(more = false) {
    const generation = ++catalogGeneration;
    const offset = more ? catalog.length : 0;
    $("catalog-error").hidden = true;
    $("catalog-empty").hidden = true;
    $("catalog-count").textContent = "Loading parts…";
    $("product-grid").setAttribute("aria-busy", "true");
    $("load-more-parts").disabled = true;
    const query = new URLSearchParams({ search: $("catalog-search").value.trim(), limit: "12", offset: String(offset) });
    if ($("catalog-category").value !== "all") query.set("category", $("catalog-category").value);
    try {
      const { response, data } = await M.requestJson(`/api/catalog?${query}`, { cache: "no-store" });
      if (generation !== catalogGeneration) return;
      if (!response.ok || !Array.isArray(data?.items) || typeof data.has_more !== "boolean" || data.items.some(p =>
          !M.ORDER_ID.test(p.part_id) || typeof p.name !== "string" || typeof p.category !== "string")) throw Error("Catalog unavailable");
      catalog = more ? [...catalog, ...data.items] : data.items;
      hasMore = data.has_more;
      for (const p of data.items) categories.add(p.category);
      const current = $("catalog-category").value;
      $("catalog-category").innerHTML = '<option value="all">All categories</option>' + [...categories].sort().map(c => `<option value="${esc(c)}">${esc(c)}</option>`).join("");
      $("catalog-category").value = current;
      $("catalog-incomplete").hidden = !data.incomplete;
      renderCatalog(); renderCart();
      if (activeOrder) { lastRendered = ""; renderOrder(activeOrder); }
    } catch {
      if (generation !== catalogGeneration) return;
      if (!more) { catalog = []; $("product-grid").replaceChildren(); }
      $("catalog-count").textContent = "Catalog unavailable — try again";
      $("catalog-error").hidden = false;
      $("catalog-empty").hidden = true;
    } finally {
      if (generation === catalogGeneration) {
        $("product-grid").setAttribute("aria-busy", "false");
        $("load-more-parts").disabled = false;
      }
    }
  }
  function saveCart() {
    if (accountId) write(`partstream.cart.user.${accountId}`, cart);
  }
  function renderSummary() {
    $("cart-count").textContent = String(cart.length);
    $("summary-lines").textContent = String(cart.length);
    $("summary-units").textContent = String(
      cart.reduce((sum, line) => sum + (Number(line.quantity) || 0), 0),
    );
  }
  function checkoutError(message) {
    $("checkout-error").textContent = message;
    $("checkout-error").hidden = !message;
  }
  function invalidatePlan() {
    plan = null; selectedOption = null; clearTimeout(expiryTimer);
    $("comparison").hidden = true;
  }
  function renderCart() {
    $("cart-empty").hidden = cart.length > 0;
    $("order-form").hidden = cart.length === 0;
    $("submit-order").disabled = locked();
    $("submit-order").textContent = comparisonBusy ? "Comparing…" : "Compare price & delivery";
    $("cart-lines").innerHTML = cart.map((line, index) =>
      `<article class="cart-line"><div class="cart-line-top"><div><h3>${esc(line.name || partName(line.part_id))}</h3><p class="part-id">${esc(line.part_id)}</p></div><button class="remove-part" type="button" data-remove="${index}" ${locked() ? "disabled" : ""} aria-label="Remove ${esc(line.part_id)}">Remove</button></div><div class="line-controls"><label>Quantity<input data-index="${index}" data-field="quantity" type="number" min="1" max="10000" step="1" value="${esc(line.quantity)}" required ${locked() ? "disabled" : ""}></label><label>Preferred arrival (local time)<input data-index="${index}" data-field="preferred_by" type="datetime-local" value="${esc(line.preferred_by)}" required ${locked() ? "disabled" : ""}></label><label>Hard deadline (optional, local time)<input data-index="${index}" data-field="hard_deadline" type="datetime-local" value="${esc(line.hard_deadline)}" ${locked() ? "disabled" : ""}></label></div><p class="form-note">Hard policies exclude later estimates. Flexible arrival may be later than your preferred date and has no hard deadline.</p></article>`).join("");
    renderSummary();
  }
  async function addPart(id) {
    if (locked()) { toast("Finish or retry the current confirmation first."); return; }
    const selected = part(id);
    if (!selected) return;
    sessionWrite("partstream.selected-part", id);
    try {
      if (!(await Auth.requireLogin("Sign in with Google to add this part to your list."))) return;
    } catch (error) { checkoutError(error.message); return; }
    if (locked() || !Auth.user) return;
    const existing = cart.find(line => line.part_id === id);
    if (existing) existing.quantity = Math.min(10000, (Number(existing.quantity) || 0) + 1);
    else {
      if (cart.length >= 20) { toast("A list can contain up to 20 part lines."); return; }
      cart.push({ client_line_id: M.newKey(), part_id: id, name: selected.name, quantity: 1,
        preferred_by: M.localInput(new Date(Date.now() + 7 * 86400000)), hard_deadline: "" });
    }
    sessionWrite("partstream.selected-part", null);
    invalidatePlan(); saveCart(); renderCart(); toast(`${selected.name} added to your list`);
  }
  function renderComparison() {
    clearTimeout(expiryTimer);
    $("comparison").hidden = !plan;
    if (!plan) return;
    const expired = Date.parse(plan.expires_at) <= Date.now();
    $("plan-notice").textContent = pendingAttempt
      ? "Confirmation outcome is uncertain. Retry this same confirmation to recover the original order; its saved request and key will be reused."
      : plan.comparison_incomplete ? "Provisional options: some sellers could not be checked. Run a fresh complete comparison before confirming."
      : expired ? "Options expired—compare again, review and confirm a fresh plan." : `Estimates valid until ${M.dateLabel(plan.expires_at)}.`;
    $("plan-options").innerHTML = plan.options.map(o =>
      `<article class="plan-card ${o.option_id === selectedOption ? "selected" : ""}"><h4>${esc(M.policies[o.policy] || "Customize each part")}</h4><p><strong>${M.money(o.parts_subtotal_cents)}</strong> parts subtotal</p><p>All parts expected by: ${esc(o.complete ? M.dateLabel(o.all_parts_eta) : "Incomplete plan")}</p><ul>${o.lines.map(l => `<li><strong>${esc(partName(l.part_id))}</strong> · ${esc(l.quantity)} units · ${esc(M.policies[l.policy] || "")}<br>${l.seller_id ? `${esc(sellerName(l.seller_id))} · ${M.money(l.unit_price_cents)} each · ${M.money(l.quantity * l.unit_price_cents)} line subtotal · estimated ${esc(M.dateLabel(l.estimated_delivery_at))}${Date.parse(l.estimated_delivery_at) > Date.parse(l.preferred_by) ? " · Later than preferred" : ""}` : esc(M.reasons[l.reason_code] || "No valid offer. Edit your list and compare again.")}</li>`).join("")}</ul><button type="button" class="button button-secondary" data-option="${esc(o.option_id)}" aria-pressed="${o.option_id === selectedOption}" ${!o.complete || plan.comparison_incomplete || expired || locked() ? "disabled" : ""}>${selectedOption === o.option_id ? "Selected" : "Choose plan"}</button></article>`).join("");
    $("confirm-order").textContent = submitting ? "Confirming…" : pendingAttempt ? "Retry same confirmation" : "Confirm order";
    $("confirm-order").disabled = submitting || comparisonBusy || (!pendingAttempt && (!selectedOption || expired || plan.comparison_incomplete));
    $("customize-parts").disabled = locked();
    $("compare-custom").disabled = locked();
    $("custom-policies").disabled = locked();
    if (!expired && !pendingAttempt) expiryTimer = setTimeout(renderComparison, Math.min(2147483647, Math.max(1, Date.parse(plan.expires_at) - Date.now())));
  }
  function renderPolicies() {
    $("policy-lines").innerHTML = cart.map(l => `<label>${esc(l.name || partName(l.part_id))}<select data-policy="${esc(l.client_line_id)}">${Object.entries(M.policies).map(([id, label]) => `<option value="${id}" ${customPolicies[l.client_line_id] === id ? "selected" : ""} ${id !== "cheapest_flexible" && !l.hard_deadline ? "disabled" : ""}>${esc(label)}</option>`).join("")}</select></label>`).join("");
  }
  async function compareParts(custom = false) {
    if (locked()) return;
    checkoutError("");
    let body;
    const intentAccount = accountId;
    try {
      body = M.validateCart(cart);
      if (!(await Auth.requireLogin("Sign in to compare your parts list."))) return;
      if (accountId !== intentAccount) return;
      if (custom) body.line_policies = { ...customPolicies };
    } catch (error) { checkoutError(error.message); return; }
    if (locked()) return;
    const generation = accountGeneration;
    comparisonBusy = true; invalidatePlan(); renderCart();
    try {
      const { response, data } = await M.requestJson("/api/sourcing/compare", { method: "POST", headers: { "Content-Type": "application/json", ...Auth.headers() }, body: JSON.stringify(body) });
      if (generation !== accountGeneration) return;
      if (!response.ok) throw Error(apiMessage(response, data));
      if (typeof data.plan_id !== "string" || !Number.isFinite(Date.parse(data.expires_at)) || typeof data.comparison_incomplete !== "boolean" || !Array.isArray(data.options) || data.options.length < 3 || data.options.length > 4 ||
          data.options.some(o => !o || typeof o.complete !== "boolean" || !Array.isArray(o.lines) || o.lines.length !== body.lines.length ||
            ![...Object.keys(M.policies), "custom"].includes(o.option_id) ||
            o.lines.some(l => !l || typeof l.part_id !== "string" || (o.complete && (!l.seller_id || !Number.isSafeInteger(l.unit_price_cents) || l.unit_price_cents <= 0 || l.currency !== "USD" || !Number.isFinite(Date.parse(l.estimated_delivery_at))))))) {
        throw Error("The comparison response could not be verified. Try again.");
      }
      plan = data;
      if (custom) selectedOption = data.options.find(o => o.option_id === "custom" && o.complete)?.option_id || null;
      $("custom-policies").hidden = !custom;
      renderPolicies();
      $("comparison-title").focus();
    } catch (error) {
      if (generation === accountGeneration) checkoutError(error.message);
    } finally {
      if (generation === accountGeneration) { comparisonBusy = false; renderCart(); renderComparison(); }
    }
  }
  function apiMessage(response, data) {
    const code = data?.code || data?.detail?.code;
    if (code === "PLAN_CHANGED" || code === "PLAN_EXPIRED") return "Options changed—review the updated plan. Compare again and confirm your choice.";
    if (response.status === 401) { void Auth.refresh().then(() => Auth.show("Sign in again to continue.")).catch(() => {}); return "Sign in again to continue."; }
    if (response.status === 403) return "Refresh your session and try again.";
    if (response.status === 503) return "A service is temporarily unavailable. Try again.";
    return typeof data?.message === "string" ? data.message : typeof data?.detail === "string" ? data.detail : "The request could not be completed. Check your list and try again.";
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
    if (line.status === "PLAN_CHANGED") return `${M.reasons[line.reason] || "Approved terms could not be met."} Existing reservations remain active; review the parts that are not reserved.`;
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
          const flexible = line.timing_mode === "FLEXIBLE";
          const attention =
            line.status === "PLAN_CHANGED" || line.flags?.reconciliation_required ||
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
          return `<section class="tracking-line"><div class="tracking-line-top"><div><h4>${esc(partName(line.part_id))}</h4><p class="part-id">${esc(line.part_id || "Part ID pending")} · Quantity ${esc(line.quantity ?? "pending")}</p></div><span class="status-badge ${badgeTone}">${esc(M.lineLabels[line.status] || "In progress")}</span></div><dl class="delivery-grid"><div><dt>Assigned seller</dt><dd>${esc(sellerName(seller?.seller_id))}</dd></div><div><dt>${line.status === "DELIVERED" ? "Delivered at" : "Estimated arrival"}</dt><dd>${esc(M.dateLabel(line.status === "DELIVERED" ? seller?.delivered_at : seller?.estimated_delivery_at))}</dd></div><div><dt>${flexible ? "Preferred arrival (flexible)" : "Your hard deadline"}</dt><dd>${esc(M.dateLabel(flexible ? line.preferred_by : line.hard_deadline || line.needed_by))}</dd></div><div><dt>Delivery</dt><dd>${esc(seller ? deliveryLabel : "Waiting for a confirmed seller")}</dd></div></dl>${line.policy ? `<p class="form-note">Approved estimate: ${esc(M.policies[line.policy])} · ${M.money(line.max_unit_price_cents)} maximum per unit · ${esc(M.dateLabel(line.latest_acceptable_delivery_at))}. ${seller?.unit_price_cents != null ? `Reserved price: ${M.money(seller.unit_price_cents)} per unit.` : "Reserved price is not yet confirmed."}</p>` : ""}${message ? `<p class="line-message ${attention ? "attention" : ""}">${esc(message)}</p>` : ""}</section>`;
        })
        .join(
          "",
        )}</div><footer class="order-card-footer"><span id="live-label" class="live-dot"></span><span>Last confirmed update: ${esc(M.dateLabel(data.last_updated))}</span></footer></article><details class="technical-details" ${detailsOpen ? "open" : ""}><summary>Technical details</summary><pre>${esc(JSON.stringify(data, null, 2))}</pre></details>`;
    renderLiveLabel();
  }
  function renderLiveLabel() {
    const label = $("live-label");
    if (label)
      label.textContent = activeOrder?.status === "PLAN_CHANGED"
        ? "Review required — check each part’s confirmed state"
        : activeOrder?.flags?.terminal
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
    const generation = accountGeneration;
    try {
      if (!(await Auth.requireLogin("Sign in to view your order."))) return;
    } catch (error) { notice(error.message); return; }
    if (generation !== accountGeneration) return;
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
  async function confirmOrder() {
    if (submitting || comparisonBusy) return;
    checkoutError("");
    let body;
    const intentAccount = accountId;
    try {
      if (!(await Auth.requireLogin("Sign in to confirm your chosen plan."))) return;
      if (accountId !== intentAccount) return;
      body = pendingAttempt?.body || M.confirmationBody(plan, selectedOption);
    } catch (error) { checkoutError(error.message); return; }
    if (submitting || !accountId) return;
    const generation = accountGeneration;
    const key = pendingAttempt?.key || submissions.get(body);
    pendingAttempt = { body, key, plan };
    sessionWrite(pendingKey(), pendingAttempt);
    submitting = true; renderCart(); renderComparison();
    try {
      const { response, data } = await M.requestJson("/api/orders", {
        method: "POST", headers: { "Content-Type": "application/json", "Idempotency-Key": key, ...Auth.headers() }, body: JSON.stringify(body),
      });
      if (generation !== accountGeneration) return;
      if (!response.ok) {
        if ([400, 404, 409, 422].includes(response.status)) {
          pendingAttempt = null; sessionWrite(pendingKey(), null); invalidatePlan();
        }
        throw Error(apiMessage(response, data));
      }
      if (typeof data.order_id !== "string" || !M.ORDER_ID.test(data.order_id) || !data.order_id.startsWith("ord-")) throw Error("The service did not return a valid tracking ID.");
      submissions.accepted(body); pendingAttempt = null; sessionWrite(pendingKey(), null);
      rememberOrder(data.order_id); cart = []; saveCart(); invalidatePlan(); renderCart();
      void startTracking(data.order_id, true);
      toast("Order accepted. Your tracking ID is ready.");
      $("tracking").scrollIntoView({ behavior: window.matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth", block: "start" });
      $("tracking-title").focus({ preventScroll: true });
    } catch (error) {
      if (generation === accountGeneration) checkoutError(`${error.message}${pendingAttempt ? " Retry the same confirmation here safely." : ""}`);
    } finally {
      if (generation === accountGeneration) { submitting = false; renderCart(); renderComparison(); }
    }
  }

  function clearTracking() {
    tracker.stop(); activeOrder = null; lastRendered = ""; trackingLive = false;
    $("tracking-id").value = "";
    $("order-result").setAttribute("aria-busy", "false");
    $("order-result").innerHTML = '<div class="tracking-empty"><p>Your order’s journey will appear here.</p><small>Track an order submitted by your account.</small></div>';
    notice("");
  }
  window.addEventListener("partstream-auth", (event) => {
    const data = event.detail;
    const nextAccount = data.user?.id || null;
    if (nextAccount !== accountId) {
      accountGeneration++;
      accountId = nextAccount;
      submitting = false; comparisonBusy = false; pendingAttempt = null;
      invalidatePlan(); clearTracking(); checkoutError("");
      const savedCart = accountId ? read(`partstream.cart.user.${accountId}`, []) : [];
      cart = Array.isArray(savedCart) ? savedCart.filter(l => M.ORDER_ID.test(l?.part_id || "") && typeof l.preferred_by === "string").slice(0, 20) : [];
      submissions = new M.SubmissionBook(session, M.newKey, `partstream.keys.${accountId}`);
      const savedAttempt = accountId ? sessionRead(pendingKey()) : null;
      if (savedAttempt?.body?.plan_id && typeof savedAttempt.key === "string" && savedAttempt.plan) {
        pendingAttempt = savedAttempt; plan = savedAttempt.plan; selectedOption = savedAttempt.body.option_id;
      }
      customPolicies = Object.fromEntries(cart.map(l => [l.client_line_id, "cheapest_flexible"]));
      renderCart(); renderPolicies(); renderComparison();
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
      if (authResult === "success" && Auth.user) {
        const selected = sessionRead("partstream.selected-part");
        if (typeof selected === "string" && M.ORDER_ID.test(selected)) {
          $("catalog-search").value = selected; void loadCatalog();
          $("catalog").scrollIntoView({ behavior: "auto" });
          $("catalog-search").focus();
          toast("You’re signed in. Your selected part is ready to add.");
        } else toast("You’re signed in. Build your list and compare when ready.");
      }
      else Auth.show("Sign-in wasn’t completed. Please try again. Your cart is saved.");
    }).catch(() => Auth.show("Sign-in is temporarily unavailable. Your cart is saved."));
  }
  $("catalog-search").addEventListener("input", () => {
    ++catalogGeneration; clearTimeout(catalogTimer);
    catalogTimer = setTimeout(() => void loadCatalog(), 250);
  });
  $("catalog-category").addEventListener("change", () => { clearTimeout(catalogTimer); void loadCatalog(); });
  $("load-more-parts").addEventListener("click", () => void loadCatalog(true));
  $("reset-search").addEventListener("click", () => { $("catalog-search").value = ""; $("catalog-category").value = "all"; void loadCatalog(); });
  $("reload-catalog").addEventListener("click", () => void loadCatalog());
  $("product-grid").addEventListener("click", (event) => {
    const button = event.target.closest("[data-add]");
    if (button) addPart(button.dataset.add);
  });
  $("cart-lines").addEventListener("click", (event) => {
    const button = event.target.closest("[data-remove]");
    if (button && !locked()) {
      invalidatePlan();
      cart.splice(Number(button.dataset.remove), 1);
      saveCart();
      renderCart();
    }
  });
  $("cart-lines").addEventListener("input", (event) => {
    const input = event.target;
    if (!locked() && input.dataset.field && cart[input.dataset.index]) {
      invalidatePlan();
      cart[input.dataset.index][input.dataset.field] = input.value;
      saveCart();
      renderSummary();
    }
  });
  $("order-form").addEventListener("submit", event => { event.preventDefault(); void compareParts(); });
  $("confirm-order").addEventListener("click", () => void confirmOrder());
  $("plan-options").addEventListener("click", event => {
    const button = event.target.closest("[data-option]");
    if (button && !locked()) { selectedOption = button.dataset.option; renderComparison(); }
  });
  $("customize-parts").addEventListener("click", () => {
    if (locked()) return;
    customPolicies = Object.fromEntries(cart.map(l => [l.client_line_id, customPolicies[l.client_line_id] || "cheapest_flexible"]));
    $("custom-policies").hidden = false; renderPolicies();
  });
  $("policy-lines").addEventListener("change", event => {
    if (event.target.dataset.policy && !locked()) {
      customPolicies[event.target.dataset.policy] = event.target.value;
      // Old custom offers cannot remain confirmable after the policy form changes.
      if (selectedOption === "custom") selectedOption = null;
      if (plan) plan.options = plan.options.filter(o => o.option_id !== "custom");
      renderComparison();
    }
  });
  $("compare-custom").addEventListener("click", () => void compareParts(true));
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
  window.addEventListener("pagehide", () => { tracker.stop(); clearTimeout(expiryTimer); clearTimeout(catalogTimer); });
  renderCart();
  renderRecent();
  void loadCatalog();
})();
