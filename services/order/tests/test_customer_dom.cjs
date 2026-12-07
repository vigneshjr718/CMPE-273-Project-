/* Optional DOM integration checks. See docs/CUSTOMER_UI_HANDOFF.md for setup. */
const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { JSDOM } = require("jsdom");
const web = path.join(__dirname, "../web");
const catalog = JSON.parse(
  fs.readFileSync(path.join(web, "catalog.json"), "utf8"),
);
const html = fs.readFileSync(path.join(web, "index.html"), "utf8");
const scripts = ["model.js", "auth.js", "app.js"].map((name) =>
  fs.readFileSync(path.join(web, name), "utf8"),
);
const eventually = async (predicate) => {
  for (let i = 0; i < 80; i++) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 2));
  }
  assert.fail("UI condition did not settle");
};

function setup(options = {}) {
  const dom = new JSDOM(html, {
    url: "http://ui.test/",
    runScripts: "outside-only",
    pretendToBeVisual: true,
  });
  const w = dom.window;
  const posts = [];
  const orders = new Map();
  let failNext = !!options.failNext;
  w.matchMedia = () => ({ matches: true });
  w.HTMLElement.prototype.scrollIntoView = () => {};
  w.fetch = async (url, opts = {}) => {
    if (url === "/auth/session") return new Response(JSON.stringify({ enabled: false, user: null, providers: [], csrf_token: null }));
    if (url === "/assets/catalog.json")
      return new Response(JSON.stringify(catalog));
    if (url === "/api/orders") {
      const body = JSON.parse(opts.body);
      posts.push({ body, key: opts.headers["Idempotency-Key"] });
      if (failNext) {
        failNext = false;
        throw new TypeError("Network lost");
      }
      const id = `ord-dom-${orders.size + 1}`;
      orders.set(id, body);
      return new Response(
        JSON.stringify({
          order_id: id,
          status: "PROCESSING",
          lines: body.lines,
        }),
        { status: 202 },
      );
    }
    if (url.startsWith("/api/status/orders/")) {
      const id = decodeURIComponent(url.split("/").at(-1));
      const body = orders.get(id);
      if (!body)
        return new Response(JSON.stringify({ code: "ORDER_NOT_YET_VISIBLE" }), {
          status: 404,
        });
      const uncertain = options.uncertain;
      const flags = {
        pending: true,
        terminal: false,
        reconciliation_required: !!uncertain,
        replaced: false,
      };
      return new Response(
        JSON.stringify({
          order_id: id,
          status: uncertain ? "RECONCILIATION_REQUIRED" : "RESERVED",
          flags,
          state_version: 6,
          created_at: new Date().toISOString(),
          last_updated: new Date().toISOString(),
          lines: body.lines.map((line, i) => ({
            ...line,
            line_id: id + "-" + i,
            status: uncertain ? "CANCELLATION_PENDING" : "RESERVED",
            reason: uncertain ? "AWAITING_TERMINAL_FENCE" : null,
            flags,
            selected_seller: uncertain
              ? null
              : {
                  seller_id: options.maliciousSeller || "seller-1",
                  estimated_delivery_at: new Date(
                    Date.now() + 86400000,
                  ).toISOString(),
                  delivery_status: "IN_TRANSIT",
                  delivered_at: null,
                },
            attempt_count: 1,
            attempts: [],
          })),
        }),
      );
    }
    throw Error("Unexpected URL " + url);
  };
  scripts.forEach((script) => w.eval(script));
  const click = (selector) => {
    const el = w.document.querySelector(selector);
    assert.ok(el, selector);
    el.click();
  };
  const input = (selector, value) => {
    const el = w.document.querySelector(selector);
    el.value = value;
    el.dispatchEvent(new w.Event("input", { bubbles: true }));
  };
  const submit = () =>
    w.document
      .querySelector("#order-form")
      .dispatchEvent(
        new w.Event("submit", { bubbles: true, cancelable: true }),
      );
  return { dom, w, doc: w.document, posts, orders, click, input, submit };
}

test("public catalog loads, paginates, searches and adds/removes real parts", async (t) => {
  const ui = setup();
  t.after(() => ui.dom.window.close());
  await eventually(
    () => ui.doc.querySelectorAll(".product-card").length === 12,
  );
  ui.click("#load-more-parts");
  assert.equal(ui.doc.querySelectorAll(".product-card").length, 24);
  ui.input("#catalog-search", "PART-0002");
  assert.equal(ui.doc.querySelectorAll(".product-card").length, 1);
  assert.equal(ui.doc.querySelector("[data-add]").dataset.add, "PART-0002");
  ui.click('[data-add="PART-0002"]');
  assert.equal(ui.doc.querySelectorAll(".cart-line").length, 1);
  assert.equal(ui.doc.querySelector("#cart-count").textContent, "1");
  ui.click('[data-remove="0"]');
  assert.equal(ui.doc.querySelector("#cart-empty").hidden, false);
  assert.equal(ui.posts.length, 0);
});

test("multi-line acceptance renders readable status and permits another order during live tracking", async (t) => {
  const ui = setup();
  t.after(() => ui.dom.window.close());
  await eventually(
    () => ui.doc.querySelectorAll(".product-card").length === 12,
  );
  ui.click('[data-add="PART-0002"]');
  ui.click('[data-add="PART-0003"]');
  ui.input('[data-index="1"][data-field="quantity"]', "2");
  ui.submit();
  await eventually(
    () =>
      ui.doc.querySelector(".order-card h3")?.textContent ===
      "Your parts are reserved",
  );
  assert.equal(ui.posts[0].body.lines.length, 2);
  assert.equal(ui.posts[0].body.lines[1].quantity, 2);
  assert.equal(ui.doc.querySelectorAll(".tracking-line").length, 2);
  assert.equal(ui.doc.querySelector(".technical-details").open, false);
  assert.equal(
    ui.doc.querySelector("#order-result").getAttribute("aria-busy"),
    "false",
  );
  ui.click('[data-add="PART-0002"]');
  assert.equal(ui.doc.querySelector("#submit-order").disabled, false);
  ui.submit();
  await eventually(
    () =>
      ui.doc.querySelector("#tracking-id").value === "ord-dom-2" &&
      ui.doc.querySelector(".order-card h3"),
  );
  assert.equal(ui.posts.length, 2);
  assert.notEqual(ui.posts[0].key, ui.posts[1].key);
  assert.equal(ui.doc.querySelectorAll("#recent-orders button").length, 2);
});

test("lost POST response leaves the cart usable and retry reuses the original key", async (t) => {
  const ui = setup({ failNext: true });
  t.after(() => ui.dom.window.close());
  await eventually(
    () => ui.doc.querySelectorAll(".product-card").length === 12,
  );
  ui.click('[data-add="PART-0002"]');
  ui.submit();
  await eventually(
    () => ui.doc.querySelector("#checkout-error").hidden === false,
  );
  assert.equal(ui.doc.querySelector("#submit-order").disabled, false);
  assert.equal(ui.doc.querySelectorAll(".cart-line").length, 1);
  ui.submit();
  await eventually(() => ui.doc.querySelector(".order-card h3"));
  assert.equal(ui.posts.length, 2);
  assert.equal(ui.posts[0].key, ui.posts[1].key);
  assert.deepEqual(ui.posts[0].body, ui.posts[1].body);
});

test("uncertain cancellation stays visibly pending rather than reported cancelled or failed", async (t) => {
  const ui = setup({ uncertain: true });
  t.after(() => ui.dom.window.close());
  await eventually(
    () => ui.doc.querySelectorAll(".product-card").length === 12,
  );
  ui.click('[data-add="PART-0002"]');
  ui.submit();
  await eventually(
    () =>
      ui.doc.querySelector(".tracking-line .status-badge")?.textContent ===
      "Checking cancellation",
  );
  assert.match(
    ui.doc.querySelector(".line-message").textContent,
    /waiting for confirmation/,
  );
  assert.equal(
    ui.doc.querySelector(".order-card h3").textContent,
    "We’re checking an issue",
  );
});

test("seller-controlled markup is shown as text and cannot create an HTML image", async (t) => {
  const ui = setup({ maliciousSeller: '<img src=x onerror="alert(1)">' });
  t.after(() => ui.dom.window.close());
  await eventually(
    () => ui.doc.querySelectorAll(".product-card").length === 12,
  );
  ui.click('[data-add="PART-0002"]');
  ui.submit();
  await eventually(() => ui.doc.querySelector(".order-card"));
  assert.equal(ui.doc.querySelectorAll("#order-result img").length, 0);
  assert.match(
    ui.doc.querySelector(".delivery-grid").textContent,
    /<img src=x/,
  );
});
