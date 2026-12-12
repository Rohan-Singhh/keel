// The shop page: place orders and watch their steps. No libraries; data is
// put on the page with textContent only.

const form = document.getElementById("order-form");
const button = document.getElementById("place");
const buttonLabel = button.querySelector(".label");
const status = document.getElementById("status");
const list = document.getElementById("order-list");
const empty = document.getElementById("empty");
const ordersError = document.getElementById("orders-error");

// Paths are relative so the page also works under keellab's /shop/ proxy
// (the public demo exposes only keellab's port). There the control room is
// the same origin's root.
if (location.pathname.startsWith("/shop/")) document.getElementById("control-room").href = "/";

// The control room runs on port 5173 of the same machine (npm run demo and
// npm run demo:one both put it there).
document.getElementById("control-room").href = `${location.protocol}//${location.hostname}:5173/`;

// The app answers a placement only once the cluster has (it retries for up
// to 15 s while a leader is elected). After this long without an answer,
// the page says it is retrying rather than just "placing".
const RETRYING_AFTER_MS = 1200;

// Words a shopper understands, for each step state the node reports.
const stateWords = {
  pending: "waiting",
  running: "in progress",
  sleeping: "waiting",
  done: "done",
  failed: "failed",
  compensating: "refunding",
  compensated: "refunded",
  compensation_failed: "refund failed",
};
const statusWords = {
  running: "In progress",
  completed: "Handed to courier",
  failed: "Failed",
  compensating: "Refunding",
  compensated: "Refunded",
  unknown: "Status unavailable",
  submitting: "Waiting for the cluster",
};

let newestPlaced = ""; // the order this page just placed, marked once in the list

/** Shows one state in the status block: placing, retrying, placed, out of stock, unconfirmed or error. */
function show(kind, title, body) {
  status.dataset.kind = kind;
  status.querySelector(".status-title").textContent = title;
  status.querySelector(".status-body").textContent = body;
  status.hidden = false;
}

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  const outOfStock = form.elements.outOfStock.checked; // as it was when the order was placed
  button.disabled = true;
  buttonLabel.textContent = "Placing order…";
  show("placing", "Placing your order", "Saving it, then starting its workflow on the cluster.");
  const slow = setTimeout(() => {
    show(
      "retrying",
      "The cluster is electing a leader, retrying",
      "Your order is saved. The shop keeps asking the cluster for up to 15 seconds, so a node going down does not lose it.",
    );
  }, RETRYING_AFTER_MS);
  try {
    const res = await fetch("orders", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ outOfStock }),
    });
    const body = await res.json().catch(() => ({}));
    if (res.status === 503 && body.code === "unconfirmed") {
      newestPlaced = body.orderId;
      show(
        "unconfirmed",
        "Order saved, not confirmed yet",
        `The cluster did not answer within 15 seconds, so order ${body.orderId} may or may not go through. If it does, it appears below; nothing is charged twice.`,
      );
    } else if (res.status === 429) {
      show("error", "Order not placed", body.error || "Too many orders at once. Try again in a moment.");
    } else if (!res.ok) {
      throw new Error(body.error || `the shop server answered ${res.status}`);
    } else {
      newestPlaced = body.order.orderId;
      if (outOfStock) {
        show(
          "out-of-stock",
          "Order placed, out of stock",
          `Order ${body.order.orderId} will not find stock, so its charge will be refunded. Follow its steps under Your orders.`,
        );
      } else {
        show("placed", "Order placed", `Order ${body.order.orderId} is on its way. Follow its four steps under Your orders.`);
      }
    }
    refresh(); // not awaited: the list can be slow while the cluster is down
  } catch (err) {
    // fetch rejects with a TypeError when nothing answers at all.
    const why = err instanceof TypeError ? "The shop server did not answer" : err.message;
    show("error", "Order not placed", `${why}. Check that the shop server and the Keel nodes are running (npm run demo), then try again.`);
  } finally {
    clearTimeout(slow);
    button.disabled = false;
    buttonLabel.textContent = "Place order";
  }
});

function el(tag, attrs = {}, text) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  if (text !== undefined) node.textContent = text;
  return node;
}

const timeFmt = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit" });

function renderOrder(o) {
  const item = el("li", { class: "order" });
  if (o.orderId === newestPlaced) {
    item.setAttribute("data-new", "");
    newestPlaced = "";
  }
  const head = el("div", { class: "order-head" });
  const id = el("span", { class: "order-id" }, o.orderId);
  id.append(el("span", { class: "order-time" }, timeFmt.format(new Date(o.at))));
  head.append(id, el("span", { class: "order-status", "data-status": o.status }, statusWords[o.status] || o.status));
  item.append(head);

  if (o.status === "submitting") {
    item.append(el("p", { class: "order-wait" }, "Saved here. The cluster has not confirmed it started yet."));
    return item;
  }
  const track = el("ol", { class: "track", "aria-label": `Steps of order ${o.orderId}` });
  const over = o.status !== "running" && o.status !== "compensating";
  for (const s of o.steps) {
    const step = el("li", { "data-status": s.status });
    // A step still pending in a finished order will never run.
    const word = over && s.status === "pending" ? "skipped" : stateWords[s.status] || s.status;
    step.append(el("span", {}, s.name), el("span", { class: "step-state" }, word));
    track.append(step);
  }
  item.append(track);
  if (o.status === "compensating") item.append(el("p", { class: "note" }, "Out of stock: refunding the charge."));
  if (o.status === "compensated") item.append(el("p", { class: "note" }, "Out of stock: the charge was refunded."));
  return item;
}

let refreshing = false;

async function refresh() {
  if (refreshing) return; // one request at a time, however slow
  refreshing = true;
  try {
    const res = await fetch("orders");
    if (!res.ok) throw new Error(String(res.status));
    const { orders } = await res.json();
    ordersError.hidden = true;
    empty.hidden = orders.length > 0;
    list.replaceChildren(...orders.map(renderOrder));
  } catch {
    ordersError.hidden = false; // the next refresh tries again
  } finally {
    refreshing = false;
  }
}

refresh();
setInterval(refresh, 1000);
