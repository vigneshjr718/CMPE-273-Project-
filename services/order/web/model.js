/* API and recovery behavior shared by the UI and dependency-free Node tests. */
(function (root) {
  "use strict";
  const ORDER_ID = /^[A-Za-z0-9_.:-]{1,128}$/;
  const statuses = {
    ACCEPTED: [
      "Order received",
      "We’ve saved your order. Seller matching will follow.",
      "normal",
    ],
    PENDING: [
      "Queued for matching",
      "Your order is saved and waiting for seller matching.",
      "normal",
    ],
    PROCESSING: [
      "Finding your parts",
      "We’re checking sellers and coordinating your parts.",
      "normal",
    ],
    RESERVED: [
      "Your parts are reserved",
      "Your parts have confirmed reservations. Follow delivery progress below.",
      "normal",
    ],
    PARTIALLY_RESERVED: [
      "Some parts are reserved",
      "Some parts are reserved; others could not be sourced. Check each line below.",
      "attention",
    ],
    FULFILLED: [
      "Your order is delivered",
      "Delivery has been confirmed for every part in this order.",
      "normal",
    ],
    PARTIALLY_FULFILLED: [
      "Your order is partly delivered",
      "Some parts were delivered and others could not be fulfilled. See the details below.",
      "attention",
    ],
    UNFULFILLED: [
      "We couldn’t fulfill this order",
      "The requested parts could not be fulfilled. Check the line details before trying a new order.",
      "failed",
    ],
    RECONCILIATION_REQUIRED: [
      "We’re checking an issue",
      "A seller outcome or delivery deadline needs attention. We’ll show confirmed progress as it becomes available.",
      "attention",
    ],
  };
  const lineLabels = {
    ACCEPTED: "Received",
    PENDING: "Queued",
    QUOTING: "Checking sellers",
    RESERVING: "Requesting reservation",
    RESERVED: "Reserved",
    UNKNOWN: "Checking with seller",
    RECONCILING: "Checking with seller",
    CANCELLATION_PENDING: "Checking cancellation",
    REPLACING: "Finding an alternative",
    DELIVERED: "Delivered",
    UNFULFILLED: "Not fulfilled",
    RECONCILIATION_REQUIRED: "Needs attention",
  };
  const reasons = {
    NO_ELIGIBLE_SELLER:
      "No seller could meet the requested quantity and deadline.",
    DEADLINE_EXPIRED: "The requested deadline has passed.",
    QUOTES_UNAVAILABLE:
      "We couldn’t establish enough seller information to make a safe decision.",
    RESERVATION_OUTCOME_UNKNOWN:
      "The seller’s response was uncertain. We’re checking the original request before making another reservation.",
    CHECKING_ORIGINAL_RESERVATION:
      "We’re checking the original request with the seller.",
    AWAITING_TERMINAL_FENCE:
      "We’re waiting for confirmation that the original reservation cannot proceed before replacing it.",
    RETRY_BUDGET_EXHAUSTED:
      "Automatic checks have reached their limit. This outcome needs investigation.",
    DELIVERY_AFTER_DEADLINE:
      "The seller’s latest delivery estimate is later than your requested deadline.",
    DELIVERY_DEADLINE_PASSED_UNCONFIRMED:
      "Your deadline has passed and delivery has not been confirmed.",
    DELIVERED_AFTER_DEADLINE:
      "Delivery was confirmed after your requested deadline.",
    DELIVERY_LOOKUP_UNAVAILABLE:
      "The latest delivery check was unavailable. The last confirmed information is shown.",
  };
  function statusInfo(status) {
    return (
      statuses[status] || [
        "Order in progress",
        "We’re waiting for more confirmed information.",
        "normal",
      ]
    );
  }
  function escapeHtml(value) {
    return String(value ?? "").replace(
      /[&<>"']/g,
      (c) =>
        ({
          "&": "&amp;",
          "<": "&lt;",
          ">": "&gt;",
          '"': "&quot;",
          "'": "&#39;",
        })[c],
    );
  }
  function dateLabel(value) {
    if (!value) return "Not confirmed yet";
    const date = new Date(value);
    if (!Number.isFinite(date.getTime())) return "Not confirmed yet";
    return new Intl.DateTimeFormat(undefined, {
      month: "short",
      day: "numeric",
      year: "numeric",
      hour: "numeric",
      minute: "2-digit",
      timeZoneName: "short",
    }).format(date);
  }
  function localInput(date) {
    const adjusted = new Date(
      date.getTime() - date.getTimezoneOffset() * 60000,
    );
    return adjusted.toISOString().slice(0, 16);
  }
  function validateCart(cart, now = Date.now()) {
    if (!cart.length) throw new Error("Add at least one part to your order.");
    if (cart.length > 100)
      throw new Error("An order can contain up to 100 different parts.");
    return {
      lines: cart.map((line) => {
        const quantity = Number(line.quantity);
        if (!Number.isInteger(quantity) || quantity < 1 || quantity > 10000) {
          throw new Error(
            `Choose a whole-number quantity from 1 to 10,000 for ${line.part_id}.`,
          );
        }
        const deadline = new Date(line.needed_by);
        if (!Number.isFinite(deadline.getTime()) || deadline.getTime() <= now) {
          throw new Error(
            `Choose a future needed-by date for ${line.part_id}.`,
          );
        }
        return {
          part_id: line.part_id,
          quantity,
          needed_by: deadline.toISOString(),
        };
      }),
    };
  }
  function newKey() {
    if (root.crypto?.randomUUID) return `web-${root.crypto.randomUUID()}`;
    if (root.crypto?.getRandomValues) {
      const bytes = root.crypto.getRandomValues(new Uint8Array(16));
      return `web-${Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("")}`;
    }
    return `web-${Date.now()}-${Math.random().toString(36).slice(2)}-${Math.random().toString(36).slice(2)}`;
  }
  class SubmissionBook {
    constructor(storage, keyFactory = newKey) {
      this.storage = storage;
      this.keyFactory = keyFactory;
      this.storageKey = "partstream.pending.v2";
      this.entries = new Map();
      try {
        const stored = JSON.parse(storage?.getItem(this.storageKey) || "[]");
        if (Array.isArray(stored))
          for (const entry of stored) {
            if (
              typeof entry?.fingerprint === "string" &&
              typeof entry?.key === "string"
            )
              this.entries.set(entry.fingerprint, entry.key);
          }
      } catch {
        /* In-memory keys remain available when storage is disabled. */
      }
    }
    save() {
      try {
        this.storage?.setItem(
          this.storageKey,
          JSON.stringify(
            Array.from(this.entries, ([fingerprint, key]) => ({
              fingerprint,
              key,
            })),
          ),
        );
      } catch {
        /* Storage may be full or disabled. */
      }
    }
    get(body) {
      const fingerprint = JSON.stringify(body);
      if (!this.entries.has(fingerprint)) {
        this.entries.set(fingerprint, this.keyFactory());
        this.save();
      }
      return this.entries.get(fingerprint);
    }
    accepted(body) {
      this.entries.delete(JSON.stringify(body));
      this.save();
    }
  }
  async function requestJson(
    url,
    options = {},
    fetcher = root.fetch.bind(root),
    timeout = 12000,
  ) {
    const controller = new AbortController();
    const parent = options.signal;
    const abort = () => controller.abort();
    if (parent?.aborted) controller.abort();
    else parent?.addEventListener("abort", abort, { once: true });
    let timedOut = false;
    const timer = setTimeout(() => {
      timedOut = true;
      controller.abort();
    }, timeout);
    try {
      const response = await fetcher(url, {
        ...options,
        credentials: "same-origin",
        signal: controller.signal,
      });
      const text = await response.text();
      let data = null;
      try {
        data = JSON.parse(text);
      } catch {
        /* HTTP failures may return HTML or an empty body. */
      }
      if (response.ok && (data === null || typeof data !== "object"))
        throw new Error("The service returned an unreadable response.");
      return { response, data };
    } catch (error) {
      if (timedOut) {
        const timeoutError = new Error("The service took too long to respond.");
        timeoutError.name = "TimeoutError";
        throw timeoutError;
      }
      throw error;
    } finally {
      clearTimeout(timer);
      parent?.removeEventListener("abort", abort);
    }
  }
  function delay(ms, signal) {
    return new Promise((resolve, reject) => {
      const abort = () => {
        clearTimeout(timer);
        reject(new DOMException("Stopped", "AbortError"));
      };
      if (signal.aborted) {
        reject(new DOMException("Stopped", "AbortError"));
        return;
      }
      const timer = setTimeout(() => {
        signal.removeEventListener("abort", abort);
        resolve();
      }, ms);
      signal.addEventListener("abort", abort, { once: true });
    });
  }
  class Tracker {
    constructor({
      onData,
      onNotice,
      onFinish,
      onAuthRequired,
      fetcher,
      interval = 2000,
      maxDuration = 15 * 60000,
    }) {
      Object.assign(this, {
        onData,
        onNotice,
        onFinish,
        onAuthRequired,
        fetcher,
        interval,
        maxDuration,
      });
      this.current = null;
    }
    stop() {
      this.current?.abort();
    }
    async track(id, knownAccepted = false) {
      this.stop();
      const control = new AbortController();
      this.current = control;
      const active = () => this.current === control && !control.signal.aborted;
      const started = Date.now();
      let missingCount = 0;
      try {
        while (active() && Date.now() - started < this.maxDuration) {
          try {
            const { response, data } = await requestJson(
              `/api/status/orders/${encodeURIComponent(id)}`,
              { signal: control.signal, cache: "no-store" },
              this.fetcher,
            );
            if (!active()) return;
            if (response.ok) {
              if (
                data.order_id !== id ||
                !Array.isArray(data.lines) ||
                typeof data.status !== "string"
              )
                throw new Error("The status response could not be verified.");
              missingCount = 0;
              this.onData(data);
              this.onNotice("");
              if (data.flags?.terminal === true) return;
            } else if (response.status === 401) {
              this.onNotice("Sign in again to view this order.");
              this.onAuthRequired?.();
              return;
            } else if (response.status === 404) {
              this.onNotice(
                knownAccepted
                  ? "Your order is accepted. We’re waiting for its first tracking update…"
                  : "This ID isn’t visible yet. Check the ID; we’ll keep checking briefly.",
              );
              if (!knownAccepted && ++missingCount >= 15) {
                this.onNotice(
                  "No status is visible for this ID yet. Check the ID or try again shortly.",
                );
                return;
              }
            } else if ([429, 500, 502, 503, 504].includes(response.status)) {
              this.onNotice(
                "Tracking is temporarily unavailable. Reconnecting; any last confirmed details remain below.",
              );
            } else {
              this.onNotice(
                data?.message ||
                  "We couldn’t look up this ID. Check it and try again.",
              );
              return;
            }
          } catch (error) {
            if (!active()) return;
            this.onNotice(
              "We couldn’t refresh tracking. Reconnecting; any last confirmed details remain below.",
            );
          }
          await delay(this.interval, control.signal);
        }
        if (active())
          this.onNotice(
            "Automatic updates are paused. Select Track order to refresh this order.",
          );
      } catch (error) {
        if (error.name !== "AbortError" && active())
          this.onNotice("Tracking paused. Select Track order to try again.");
      } finally {
        if (this.current === control) this.onFinish?.();
      }
    }
  }
  const api = {
    ORDER_ID,
    statusInfo,
    lineLabels,
    reasons,
    escapeHtml,
    dateLabel,
    localInput,
    validateCart,
    SubmissionBook,
    requestJson,
    Tracker,
  };
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.PartStreamModel = Object.freeze(api);
})(typeof window !== "undefined" ? window : globalThis);
