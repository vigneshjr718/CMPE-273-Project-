const { test } = require("node:test");
const assert = require("node:assert/strict");
const M = require("../web/model.js");

const body = {
  lines: [
    {
      part_id: "PART-0002",
      quantity: 1,
      preferred_by: "2030-01-01T00:00:00.000Z",
    },
  ],
};
const store = () => {
  const data = new Map();
  return {
    getItem: (k) => data.get(k) || null,
    setItem: (k, v) => data.set(k, v),
  };
};
const reply = (id, status = "FULFILLED", terminal = true) =>
  new Response(
    JSON.stringify({ order_id: id, status, flags: { terminal }, lines: [] }),
    { status: 200 },
  );

test("uncertain acceptance retains the same key across reload and intervening edits", () => {
  const storage = store();
  let counter = 0;
  const book = new M.SubmissionBook(storage, () => `key-${++counter}`);
  assert.equal(book.get(body), "key-1");
  const changed = { lines: [{ ...body.lines[0], quantity: 2 }] };
  assert.equal(book.get(changed), "key-2");
  const reloaded = new M.SubmissionBook(storage, () => `key-${++counter}`);
  assert.equal(reloaded.get(body), "key-1");
  assert.equal(reloaded.get(changed), "key-2");
});

test("successful acceptance allows an intentional new order with the same parts", () => {
  let counter = 0;
  const book = new M.SubmissionBook(store(), () => `key-${++counter}`);
  const key = book.get(body);
  book.accepted(body);
  assert.notEqual(book.get(body), key);
});

test("blocked browser storage still protects same-page retries", () => {
  const broken = {
    getItem() {
      throw Error("blocked");
    },
    setItem() {
      throw Error("blocked");
    },
  };
  const book = new M.SubmissionBook(broken, () => Math.random().toString());
  assert.equal(book.get(body), book.get(body));
});

test("multiple parts retain quantities and distinct deadlines normalized to UTC", () => {
  const cart = [
    {
      part_id: "PART-0002",
      quantity: "2",
      preferred_by: "2030-01-02T12:00:00-08:00",
    },
    { part_id: "PART-0003", quantity: 1, preferred_by: "2030-01-04T16:00:00Z" },
  ];
  const result = M.validateCart(cart, Date.parse("2029-01-01T00:00:00Z"));
  assert.equal(result.lines.length, 2);
  assert.equal(result.lines[0].quantity, 2);
  assert.equal(result.lines[0].preferred_by, "2030-01-02T20:00:00.000Z");
  assert.equal(result.lines[1].preferred_by, "2030-01-04T16:00:00.000Z");
});

test("empty orders, fractional quantities and expired/invalid dates are rejected", () => {
  assert.throws(() => M.validateCart([]));
  for (const quantity of [0, -1, 1.5, 10001, "no"])
    assert.throws(() => M.validateCart([{ ...body.lines[0], quantity }], 0));
  assert.throws(() =>
    M.validateCart([{ ...body.lines[0], preferred_by: "yesterday" }], 0),
  );
  assert.throws(() => M.validateCart(body.lines, Date.parse("2031-01-01")));
});

test("late response from an aborted earlier lookup cannot replace the newer order", async () => {
  const updates = [];
  let oldResolve;
  let finishes = 0;
  const fetcher = (url) =>
    url.endsWith("/ord-A")
      ? new Promise((resolve) => {
          oldResolve = resolve;
        })
      : Promise.resolve(reply("ord-B"));
  const tracker = new M.Tracker({
    fetcher,
    onData: (data) => updates.push(data.order_id),
    onNotice: () => {},
    onFinish: () => finishes++,
  });
  const old = tracker.track("ord-A");
  const current = tracker.track("ord-B");
  await current;
  oldResolve(reply("ord-A"));
  await old;
  assert.deepEqual(updates, ["ord-B"]);
  assert.equal(finishes, 1);
});

test("nonterminal reserved status continues polling until actual terminal evidence", async () => {
  let calls = 0;
  const states = [];
  const tracker = new M.Tracker({
    interval: 0,
    fetcher: async () =>
      ++calls === 1 ? reply("ord-live", "RESERVED", false) : reply("ord-live"),
    onData: (data) => states.push(data.status),
    onNotice: () => {},
  });
  await tracker.track("ord-live", true);
  assert.deepEqual(states, ["RESERVED", "FULFILLED"]);
});

test("transient status failure retries without inventing an order failure", async () => {
  let calls = 0;
  const notices = [];
  const updates = [];
  const tracker = new M.Tracker({
    interval: 0,
    fetcher: async () =>
      ++calls === 1 ? new Response("{}", { status: 503 }) : reply("ord-retry"),
    onData: (data) => updates.push(data.status),
    onNotice: (message) => notices.push(message),
  });
  await tracker.track("ord-retry", true);
  assert.deepEqual(updates, ["FULFILLED"]);
  assert.match(notices[0], /temporarily unavailable/);
});

test("unknown manual lookup is not falsely described as an accepted order", async () => {
  const notices = [];
  const tracker = new M.Tracker({
    interval: 0,
    fetcher: async () => new Response("{}", { status: 404 }),
    onData: () => assert.fail("no order found"),
    onNotice: (message) => notices.push(message),
  });
  await tracker.track("ord-unknown", false);
  assert.equal(notices.length, 16);
  assert.ok(notices.every((message) => !message.includes("is accepted")));
  assert.match(notices.at(-1), /Check the ID/);
});

test("a POST timeout does not discard its uncertain operation key", async () => {
  const book = new M.SubmissionBook(store(), () => "stable-key");
  const key = book.get(body);
  const fetcher = (_url, opts) =>
    new Promise((_resolve, reject) =>
      opts.signal.addEventListener("abort", () =>
        reject(new DOMException("aborted", "AbortError")),
      ),
    );
  await assert.rejects(
    M.requestJson("/api/orders", { method: "POST" }, fetcher, 5),
    { name: "TimeoutError" },
  );
  assert.equal(book.get(body), key);
});

test("unknown statuses remain in progress and uncertain outcomes are not labelled failed", () => {
  assert.equal(M.statusInfo("A_FUTURE_STATE")[0], "Order in progress");
  assert.equal(M.lineLabels.UNKNOWN, "Checking with seller");
  assert.equal(M.lineLabels.CANCELLATION_PENDING, "Checking cancellation");
  assert.equal(M.statusInfo("RECONCILIATION_REQUIRED")[2], "attention");
});

test("API-controlled strings are escaped before HTML rendering", () => {
  assert.equal(
    M.escapeHtml('<img src=x onerror="x">&\''),
    "&lt;img src=x onerror=&quot;x&quot;&gt;&amp;&#39;",
  );
});

test('new comparisons bound list size and preserve flexible preferred date without a fake hard deadline', () => {
 const line={client_line_id:'line-1',part_id:'PART-0002',quantity:1,preferred_by:'2030-01-02T00:00:00Z',hard_deadline:''};
 assert.equal(M.validateCart([line],0).lines[0].hard_deadline,null);
 assert.throws(()=>M.validateCart(Array.from({length:21},(_,i)=>({...line,client_line_id:`line-${i}`})),0));
 assert.throws(()=>M.validateCart([line,line],0));
 assert.throws(()=>M.validateCart([{...line,part_id:'invalid/part'}],0));
});
test('confirmation references only a complete unexpired server snapshot',()=>{
 const plan={plan_id:'opaque-plan',expires_at:'2030-01-01T00:00:00Z',comparison_incomplete:false,options:[{option_id:'custom',complete:true}]};
 assert.deepEqual(M.confirmationBody(plan,'custom',0),{plan_id:'opaque-plan',option_id:'custom'});
 assert.throws(()=>M.confirmationBody({...plan,comparison_incomplete:true},'custom',0));
 assert.throws(()=>M.confirmationBody(plan,'custom',Date.parse('2031-01-01')));
 assert.throws(()=>M.confirmationBody(plan,'unknown',0));
});
