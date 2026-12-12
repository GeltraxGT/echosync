"use strict";
/* EchoSync demo: real CRDT merge in the browser, mirroring CONTRACT.md /
   SPEC.md semantics — LWW by (lamport, replica), OR-set add-wins,
   PN-counter per-replica max, dedup by (replica, seq). No scripted outcome:
   sync exchanges delta ops and each replica applies them. */

function createReplica(id) {
  return {
    id: id,
    clock: {},          // replica -> highest seq observed
    lamport: 0,
    log: [],            // op dicts, local + applied remote
    seen: new Set(),    // "replica:seq"
    lww: {},            // key -> [value, lamport, replica]
    orset: {},          // elem -> {adds: [[r,s]..], removes: [[r,s]..]}
    counter: { p: {}, n: {} },
  };
}

function tagKey(tag) { return tag[0] + ":" + tag[1]; }

function applyOp(rep, op) {
  const key = tagKey(op.id);
  if (rep.seen.has(key)) return false;               // dedup: at-least-once safe
  rep.seen.add(key);
  rep.log.push(op);
  const origin = op.id[0], seq = op.id[1];
  rep.clock[origin] = Math.max(rep.clock[origin] || 0, seq);
  rep.lamport = Math.max(rep.lamport, op.ts[0]);

  if (op.type === "lww.set") {
    const cur = rep.lww[op.key];
    if (!cur || op.ts[0] > cur[1] || (op.ts[0] === cur[1] && op.ts[1] > cur[2])) {
      rep.lww[op.key] = [op.value, op.ts[0], op.ts[1]];
    }
  } else if (op.type === "orset.add") {
    const e = rep.orset[op.elem] || (rep.orset[op.elem] = { adds: [], removes: [] });
    if (!e.adds.some((t) => tagKey(t) === tagKey(op.tag))) e.adds.push(op.tag.slice());
  } else if (op.type === "orset.remove") {
    const e = rep.orset[op.elem] || (rep.orset[op.elem] = { adds: [], removes: [] });
    for (const t of op.tags) {
      if (!e.removes.some((r) => tagKey(r) === tagKey(t))) e.removes.push(t.slice());
    }
  } else if (op.type === "counter.inc") {
    rep.counter.p[origin] = Math.max(rep.counter.p[origin] || 0, op.total);
  } else if (op.type === "counter.dec") {
    rep.counter.n[origin] = Math.max(rep.counter.n[origin] || 0, op.total);
  }
  return true;
}

function localOp(rep, type, fields) {
  const seq = (rep.clock[rep.id] || 0) + 1;
  rep.lamport += 1;
  const op = Object.assign(
    { id: [rep.id, seq], type: type, ts: [rep.lamport, rep.id] }, fields);
  applyOp(rep, op);
  return op;
}

function setTitle(rep, value) {
  return localOp(rep, "lww.set", { key: "title", value: value });
}
function addTag(rep, elem) {
  const seq = (rep.clock[rep.id] || 0) + 1;
  return localOp(rep, "orset.add", { elem: elem, tag: [rep.id, seq] });
}
function removeTag(rep, elem) {
  const e = rep.orset[elem];
  const tags = e ? e.adds.map((t) => t.slice()) : [];   // only observed adds
  return localOp(rep, "orset.remove", { elem: elem, tags: tags });
}
function bump(rep, delta) {
  if (delta > 0) {
    return localOp(rep, "counter.inc",
      { amount: delta, total: (rep.counter.p[rep.id] || 0) + delta });
  }
  return localOp(rep, "counter.dec",
    { amount: -delta, total: (rep.counter.n[rep.id] || 0) + (-delta) });
}

function elements(rep) {
  return Object.keys(rep.orset).filter((elem) => {
    const e = rep.orset[elem];
    const removed = new Set(e.removes.map(tagKey));
    return e.adds.some((t) => !removed.has(tagKey(t)));   // add-wins
  }).sort();
}
function counterValue(rep) {
  const sum = (m) => Object.values(m).reduce((a, b) => a + b, 0);
  return sum(rep.counter.p) - sum(rep.counter.n);
}
function vector(rep) { return Object.assign({}, rep.clock); }
function opsSince(rep, peerVector) {
  return rep.log.filter((op) => op.id[1] > (peerVector[op.id[0]] || 0));
}
function canonicalState(rep) {
  const orset = {};
  for (const elem of Object.keys(rep.orset).sort()) {
    const e = rep.orset[elem];
    const sortTags = (tags) => tags.map((t) => t.slice())
      .sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : a[1] - b[1]));
    orset[elem] = { adds: sortTags(e.adds), removes: sortTags(e.removes) };
  }
  return JSON.stringify({
    lww: rep.lww, orset: orset, counter: rep.counter, clock: rep.clock,
  });
}
function approxBytes(obj) { return JSON.stringify(obj).length; }

/* ---------------- demo wiring ---------------- */

const phone = createReplica("phone");
const laptop = createReplica("laptop");
const devices = [
  { rep: phone, peer: laptop, label: "Phone", rootId: "device-a" },
  { rep: laptop, peer: phone, label: "Laptop", rootId: "device-b" },
];

// Seed a shared document, then deliver the seed ops so both start converged.
for (const op of [setTitle(phone, "Untitled note"), addTag(phone, "inbox")]) {
  applyOp(laptop, op);
}

const $ = (sel, root) => (root || document).querySelector(sel);
const reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)");
let busy = false;

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[c]));
}

function describeOp(op) {
  const who = op.id[0] + "#" + op.id[1];
  switch (op.type) {
    case "lww.set": return who + " set title = " + JSON.stringify(op.value) +
      " (lamport " + op.ts[0] + ")";
    case "orset.add": return who + " add tag " + JSON.stringify(op.elem);
    case "orset.remove": return who + " remove tag " + JSON.stringify(op.elem) +
      " (cancels " + op.tags.length + " observed add" + (op.tags.length === 1 ? "" : "s") + ")";
    case "counter.inc": return who + " counter +" + op.amount + " (P total " + op.total + ")";
    case "counter.dec": return who + " counter −" + op.amount + " (N total " + op.total + ")";
    default: return who + " " + op.type;
  }
}

function pendingOps(dev) {
  return dev.rep.log.filter(
    (op) => op.id[0] === dev.rep.id && op.id[1] > (dev.peer.clock[dev.rep.id] || 0));
}

function render() {
  const partitioned = $("#partition-toggle").checked;
  for (const dev of devices) {
    const root = document.getElementById(dev.rootId);
    const badge = $("[data-net]", root);
    badge.textContent = partitioned ? "○ Offline (partitioned)" : "● Online";
    badge.classList.toggle("is-offline", partitioned);

    const titleEntry = dev.rep.lww.title;
    const titleInput = $("[data-title]", root);
    if (!titleInput.dataset.dirty) {
      titleInput.value = titleEntry ? titleEntry[0] : "";
    }
    $("[data-title-meta]", root).textContent = titleEntry
      ? "Winning write: lamport " + titleEntry[1] + " from " + titleEntry[2] + "."
      : "No title written yet.";

    const tags = elements(dev.rep);
    $("[data-tags]", root).innerHTML = tags.length
      ? tags.map((t) =>
          '<li class="tag"><span>' + escapeHtml(t) + '</span>' +
          '<button type="button" data-remove-tag="' + escapeHtml(t) +
          '" aria-label="Remove tag ' + escapeHtml(t) + " on " + dev.label +
          '">×</button></li>').join("")
      : '<li class="empty">No tags.</li>';

    $("[data-counter]", root).textContent = String(counterValue(dev.rep));

    const pending = pendingOps(dev);
    const pendingIds = new Set(pending.map((op) => tagKey(op.id)));
    $("[data-pending]", root).textContent = pending.length
      ? "— " + pending.length + " queued, not yet synced"
      : "— all synced";
    $("[data-oplog]", root).innerHTML = dev.rep.log.map((op) => {
      const queued = pendingIds.has(tagKey(op.id));
      return '<li' + (queued ? ' class="queued"' : "") + ">" +
        escapeHtml(describeOp(op)) + (queued ? " · queued" : "") + "</li>";
    }).join("");
    const logEl = $("[data-oplog]", root);
    logEl.scrollTop = logEl.scrollHeight;
  }

  const converged = canonicalState(phone) === canonicalState(laptop);
  const totalPending = devices.reduce((n, d) => n + pendingOps(d).length, 0);
  const status = $("#converged-status");
  status.classList.toggle("is-converged", converged);
  status.classList.toggle("is-diverged", !converged);
  status.textContent = converged
    ? "✓ Converged — both devices hold identical state."
    : "◐ Diverged — " + totalPending + " op" + (totalPending === 1 ? "" : "s") +
      " not yet exchanged" + (partitioned ? " (network partitioned)." : ". Press Sync now.");

  $("#sync-btn").disabled = busy || partitioned;
  $("#sync-btn").textContent = partitioned ? "Sync now (offline)" : "Sync now";
  $("#scenario-btn").disabled = busy;
  $("#partition-toggle").disabled = busy;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, reducedMotion.matches ? 0 : ms));
}

function animatePacket(fromDev, toDev, label) {
  if (reducedMotion.matches) return Promise.resolve();
  const layer = $("#packet-layer");
  const stage = layer.parentElement.getBoundingClientRect();
  const a = document.getElementById(fromDev.rootId).getBoundingClientRect();
  const b = document.getElementById(toDev.rootId).getBoundingClientRect();
  const x1 = a.left + a.width / 2 - stage.left, y1 = a.top + 44 - stage.top;
  const x2 = b.left + b.width / 2 - stage.left, y2 = b.top + 44 - stage.top;
  const el = document.createElement("span");
  el.className = "packet";
  el.textContent = label;
  el.style.left = x1 + "px";
  el.style.top = y1 + "px";
  layer.appendChild(el);
  const dx = x2 - x1, dy = y2 - y1;
  const arc = Math.abs(dx) > Math.abs(dy) ? { x: dx / 2, y: dy / 2 - 46 }
                                           : { x: dx / 2 - 46, y: dy / 2 };
  const anim = el.animate([
    { transform: "translate(-50%,-50%) translate(0px,0px)", opacity: 0 },
    { transform: "translate(-50%,-50%) translate(" + arc.x + "px," + arc.y + "px)", opacity: 1, offset: 0.5 },
    { transform: "translate(-50%,-50%) translate(" + dx + "px," + dy + "px)", opacity: 0 },
  ], { duration: 950, easing: "ease-in-out" });
  return anim.finished.catch(() => {}).then(() => el.remove());
}

async function syncNow() {
  if (busy || $("#partition-toggle").checked) return;
  busy = true; render();
  // Delta each way, computed from the peer's vector — exactly ops_since.
  const toLaptop = opsSince(phone, vector(laptop));
  const toPhone = opsSince(laptop, vector(phone));
  const deltaMsg = (from, ops) => ({ type: "delta", from: from.id, vector: vector(from), ops: ops });
  const bytesToLaptop = approxBytes(deltaMsg(phone, toLaptop));
  const bytesToPhone = approxBytes(deltaMsg(laptop, toPhone));
  const fullBytes = approxBytes(JSON.parse(canonicalState(phone))) +
                    approxBytes(JSON.parse(canonicalState(laptop)));

  const flights = [];
  if (toLaptop.length) flights.push(animatePacket(devices[0], devices[1],
    toLaptop.length + " ops · ~" + bytesToLaptop + " B →"));
  if (toPhone.length) flights.push(animatePacket(devices[1], devices[0],
    "← " + toPhone.length + " ops · ~" + bytesToPhone + " B"));
  await Promise.all(flights);

  for (const op of toLaptop) applyOp(laptop, op);
  for (const op of toPhone) applyOp(phone, op);

  const deltaTotal = (toLaptop.length ? bytesToLaptop : 0) +
                     (toPhone.length ? bytesToPhone : 0);
  $("#sync-report").textContent = (toLaptop.length || toPhone.length)
    ? "Sync: Phone → Laptop " + toLaptop.length + " ops (~" + bytesToLaptop +
      " B delta), Laptop → Phone " + toPhone.length + " ops (~" + bytesToPhone +
      " B delta). Delta total ~" + deltaTotal + " B vs ~" + fullBytes +
      " B to send both full states."
    : "Sync: nothing to exchange — both vectors already match.";
  busy = false; render();
}

async function runScenario() {
  if (busy) return;
  busy = true; render();
  $("#sync-report").textContent =
    "Scenario: partitioning the network, editing on both devices, then healing and syncing…";
  $("#partition-toggle").checked = true; render();
  await sleep(500);

  const steps = [
    () => setTitle(phone, "Field notes (phone)"),
    () => setTitle(laptop, "Field notes (laptop)"),   // concurrent LWW writes
    () => addTag(phone, "urgent"),
    () => addTag(laptop, "review"),
    () => addTag(phone, "inbox"),                     // concurrent re-add…
    () => removeTag(laptop, "inbox"),                 // …vs remove: add-wins
    () => { bump(phone, 1); bump(phone, 1); },
    () => bump(laptop, -1),
  ];
  for (const step of steps) { step(); render(); await sleep(450); }

  $("#sync-report").textContent =
    "Scenario: edits queued on both sides while partitioned. Healing the network and syncing…";
  await sleep(600);
  $("#partition-toggle").checked = false;
  busy = false; render();
  await syncNow();
  const winner = phone.lww.title;
  $("#sync-report").textContent +=
    " Title winner: " + JSON.stringify(winner[0]) + " (lamport " + winner[1] +
    ", " + winner[2] + "). Tag “inbox” survived the remove (add-wins).";
}

function wireDevice(dev) {
  const root = document.getElementById(dev.rootId);
  const titleInput = $("[data-title]", root);
  titleInput.addEventListener("input", () => { titleInput.dataset.dirty = "1"; });
  const commitTitle = () => {
    const value = titleInput.value.trim();
    delete titleInput.dataset.dirty;
    if (value && value !== (dev.rep.lww.title || [])[0]) setTitle(dev.rep, value);
    render();
  };
  $("[data-set-title]", root).addEventListener("click", commitTitle);
  titleInput.addEventListener("keydown", (e) => {
    if (e.key === "Enter") { e.preventDefault(); commitTitle(); }
  });

  $("[data-add-tag-form]", root).addEventListener("submit", (e) => {
    e.preventDefault();
    const input = $("[data-new-tag]", root);
    const elem = input.value.trim();
    if (elem) { addTag(dev.rep, elem); input.value = ""; }
    render();
    input.focus();
  });
  $("[data-tags]", root).addEventListener("click", (e) => {
    const btn = e.target.closest("[data-remove-tag]");
    if (btn) { removeTag(dev.rep, btn.dataset.removeTag); render(); }
  });
  $("[data-inc]", root).addEventListener("click", () => { bump(dev.rep, 1); render(); });
  $("[data-dec]", root).addEventListener("click", () => { bump(dev.rep, -1); render(); });
}

function init() {
  devices.forEach(wireDevice);
  $("#partition-toggle").addEventListener("change", render);
  $("#sync-btn").addEventListener("click", syncNow);
  $("#scenario-btn").addEventListener("click", runScenario);
  $("#loading").hidden = true;
  $("#app").hidden = false;
  render();
}

// Brief loading state while the demo boots; everything is local, no network.
window.addEventListener("DOMContentLoaded", () => setTimeout(init, 150));

// Exposed for manual inspection in devtools.
window.EchoSyncDemo = { phone, laptop, applyOp, opsSince, canonicalState, elements, counterValue };
