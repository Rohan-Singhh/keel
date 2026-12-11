// The shop page: place orders and watch their steps. No libraries; data is
// put on the page with textContent only.

const form = document.getElementById("order-form");
const button = document.getElementById("place");
const message = document.getElementById("message");
const list = document.getElementById("order-list");
const empty = document.getElementById("empty");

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
  completed: "Delivered to courier",
  failed: "Failed",
  compensating: "Refunding",
  compensated: "Refunded",
  unknown: "Unknown",
  submitting: "Waiting for the cluster",
};

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  button.disabled = true;
  message.classList.remove("error");
  message.textContent = "Placing order…";
  try {
    const res = await fetch("/orders", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ outOfStock: form.elements.outOfStock.checked }),
    });
    const body = await res.json();
    if (res.status === 503 && body.code === "unconfirmed") {
      message.textContent = `Order ${body.orderId} is on record, but the cluster has not confirmed it yet. It may still go through.`;
      await refresh();
      return;
    }
    if (!res.ok) throw new Error(body.error || `the app answered ${res.status}`);
    message.textContent = `Order ${body.order.orderId} placed.`;
    await refresh();
  } catch (err) {
    message.classList.add("error");
    message.textContent = `Order not placed: ${err.message}. Is keeld running?`;
  } finally {
    button.disabled = false;
  }
});

function el(tag, attrs = {}, text) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  if (text !== undefined) node.textContent = text;
  return node;
}

function renderOrder(o) {
  const item = el("li", { class: "order" });
  const head = el("div", { class: "order-head" });
  head.append(
    el("span", { class: "order-id" }, o.orderId),
    el("span", { class: "order-status", "data-status": o.status }, statusWords[o.status] || o.status),
  );
  const track = el("ol", { class: "track", "aria-label": `Steps of order ${o.orderId}` });
  const over = o.status !== "running" && o.status !== "compensating";
  for (const s of o.steps) {
    const step = el("li", { "data-status": s.status });
    // A step still pending in a finished order will never run.
    const word = over && s.status === "pending" ? "skipped" : stateWords[s.status] || s.status;
    step.append(el("span", {}, s.name), el("span", { class: "step-state" }, word));
    track.append(step);
  }
  item.append(head, track);
  if (o.status === "compensated" || o.status === "compensating") {
    item.append(el("p", { class: "note" }, "Out of stock: the charge was refunded."));
  }
  return item;
}

async function refresh() {
  try {
    const res = await fetch("/orders");
    if (!res.ok) return;
    const { orders } = await res.json();
    empty.hidden = orders.length > 0;
    list.replaceChildren(...orders.map(renderOrder));
  } catch {
    // the app is restarting; the next refresh will catch up
  }
}

refresh();
setInterval(refresh, 1000);
