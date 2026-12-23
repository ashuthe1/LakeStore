// The end-to-end picture: the client, the Raft log of every node, and the
// storage engine of one of them. Every part a request can visit carries a
// data-place, and parcels move between those.
import { $, h, num, plural, bytes, meter, isInternal } from "./util.js";
import { nodes, view, live, leader, selected, describeNode, light, post } from "./cluster.js";

const COLUMNS = 5;
const MEMTABLE_ROWS = 6;
const MAX_NAMED_FILES = 8;
const refs = {};
const actions = {};

export function buildPicture({ onSelect, onFault, onFlush, onCompact, onFile }) {
  actions.onFile = onFile;
  refs.answer = $("#answer");
  refs.rate = h("p", { class: "rate" });
  refs.spark = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  refs.spark.setAttribute("viewBox", "0 0 89 22");
  refs.spark.setAttribute("preserveAspectRatio", "none");
  refs.spark.setAttribute("class", "spark");
  $(".client").append(refs.spark, refs.rate);

  refs.index = h("div", { class: "cells" });
  const rows = [...nodes.values()].map(node => {
    const r = {
      light: light("good"), role: h("span", { class: "role" }), status: h("small"), cells: h("div", { class: "cells" }),
      cut: h("button", { onclick: () => onFault(node, { isolated: !node.state?.fault.isolated }) }),
      delay: h("select", { onchange: e => onFault(node, { delay_ms: Number(e.target.value) }) },
        [0, 20, 100, 300].map(ms => h("option", { value: ms }, ms ? `${ms} ms` : "none"))),
    };
    r.menu = h("details", { class: "menu" }, h("summary", { "aria-label": `Break node ${node.id}`, "data-tip": "Cut its network or slow it down" }, "Break"),
      h("div", {}, r.cut, h("label", {}, "Delay its messages by", r.delay)));
    refs[node.id] = r;
    return [
      h("div", { class: "who", "data-place": `node:${node.id}` },
        h("div", {}, r.light, h("b", {}, `Node ${node.id}`), r.role), r.status, r.menu),
      r.cells];
  });

  refs.switch = h("div", { class: "segments" }, [...nodes.keys()].map(id =>
    h("button", { "data-node": id, onclick: () => onSelect(id) }, `Node ${id}`)));
  refs.flush = h("button", { onclick: onFlush, "data-tip": "What happens on its own once the memtable is full" }, "Write memtable to disk");
  refs.compact = h("button", { onclick: onCompact, "data-tip": "What happens on its own once a level is full" }, "Merge a level down");
  refs.memory = h("div", { class: "memory" });
  refs.disk = h("div", { class: "disk" });
  refs.routes = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  refs.routes.setAttribute("class", "routes");

  $("#picture").append(
    h("div", { class: "zone raft" },
      h("div", { class: "head" }, h("h2", {}, "Raft log"), h("small", {}, "the same list of writes on every node"),
        h("ul", { class: "legend" }, h("li", { class: "applied" }, "applied"), h("li", { class: "committed" }, "committed"), h("li", { class: "pending" }, "uncommitted"))),
      h("div", { class: "logs" }, h("span"), refs.index, rows)),
    h("div", { class: "zone storage" },
      h("div", { class: "head" }, h("h2", {}, "Storage engine"), refs.switch, h("div", { class: "buttons" }, refs.flush, refs.compact)),
      h("div", { class: "tree" }, refs.memory, refs.disk)),
    refs.routes);
}

export function setAnswer(text) { refs.answer.textContent = text; }

// scene is what a story step wants to show in place of the live state:
// {raft: {index, entry, seen, committed, applied}, storage, marks, answer, focus}
export function renderPicture(scene = {}) {
  $("#picture").dataset.focus = scene.focus ?? "";
  if (scene.answer != null) setAnswer(scene.answer);
  renderNodes(scene.marks ?? {});
  renderLogs(scene.raft);
  const node = selected();
  for (const b of refs.switch.children) b.setAttribute("aria-pressed", Number(b.dataset.node) === view.selected);
  refs.flush.disabled = refs.compact.disabled = !node?.state;
  renderStorage(scene.storage ?? node?.state?.storage, scene.marks ?? {}, node);
  renderRate();
}

function renderNodes(marks) {
  for (const node of nodes.values()) {
    const r = refs[node.id], st = node.state;
    const [role, status, cls] = describeNode(node);
    r.light.className = `light ${cls}`;
    r.role.className = `role ${role}`;
    r.role.textContent = role;
    r.status.className = cls === "good" ? "" : cls;
    r.status.textContent = st?.fault.delay_ms ? `${status}, ${st.fault.delay_ms} ms slow` : status;
    r.cut.textContent = st?.fault.isolated ? "Reconnect to the others" : "Cut off from the others";
    r.menu.hidden = !st;
    const broken = !!st && (st.fault.isolated || st.fault.delay_ms > 0);
    r.menu.classList.toggle("on", broken);
    r.menu.firstChild.textContent = broken ? "Repair" : "Break";
    r.menu.closest(".who").classList.toggle("now", !!marks[`node:${node.id}`]);
    if (st && document.activeElement !== r.delay) r.delay.value = st.fault.delay_ms;
  }
}

function renderRate() {
  const samples = (leader() ?? live()[0])?.samples ?? [];
  const peak = Math.max(10, ...samples.map(s => s.rate));
  refs.rate.textContent = `${num(Math.round(samples.at(-1)?.rate ?? 0))} writes per second`;
  const points = samples.map((s, i) => `${90 - samples.length + i},${(21 - 19 * s.rate / peak).toFixed(1)}`);
  refs.spark.innerHTML = points.length < 2 ? "" : `<path d="M${points.join(" L")}" vector-effect="non-scaling-stroke"/>`;
}

// ---- Raft ----

function entryText(e) {
  if (e.noop) return ["new leader", `term ${e.term}`];
  const op = e.ops?.[0], more = (e.op_count ?? 1) - 1;
  if (!op || isInternal(op.key)) return ["", ""];
  return [op.key, more > 0 ? `and ${num(more)} more` : op.op === "DEL" ? "deleted" : op.value ?? ""];
}

function renderLogs(pinned) {
  const longest = Math.max(1, ...live().map(n => n.state.raft.last_log_index));
  const commit = Math.max(1, ...live().map(n => n.state.raft.commit_index));
  const last = pinned ? pinned.index : Math.max(Math.min(longest, commit + 2), Math.min(longest, COLUMNS));
  const first = Math.max(1, last - COLUMNS + 1);
  const range = Array.from({ length: COLUMNS }, (_, i) => first + i);

  refs.index.replaceChildren(...range.map(i => h("span", { class: "index" }, i <= last ? `#${num(i)}` : "")));
  for (const node of nodes.values()) {
    const byIndex = new Map((node.state?.raft_log_decoded ?? []).map(e => [e.index, e]));
    refs[node.id].cells.replaceChildren(...range.map(i => {
      const mine = pinned && i === pinned.index;
      let e = byIndex.get(i), state = "missing";
      if (mine) {
        e = pinned.entry;
        state = pinned.applied?.includes(node.id) ? "applied" : pinned.committed?.includes(node.id) ? "committed"
          : pinned.seen?.includes(node.id) ? "pending" : "missing";
      } else if (e) {
        state = i <= node.state.fsm_applied ? "applied" : i <= node.state.raft.commit_index ? "committed" : "pending";
      } else if (node.state && i < node.state.raft.first_log_index) {
        state = "compacted";
      }
      const [key, value] = state === "missing" ? ["", ""] : state === "compacted" ? ["", "in snapshot"] : entryText(e);
      const name = { applied: "applied", committed: "committed, not applied yet", pending: "not committed yet" }[state];
      return h("div", {
        class: `entry ${state}${mine && state !== "missing" ? " mine" : ""}`,
        "data-place": mine || (!pinned && i === Math.min(last, longest)) ? `log:${node.id}` : null,
        "data-tip": name && `Entry #${num(i)} of term ${e.term}: ${name}\n${key} ${value}`,
      }, h("b", {}, key), h("span", {}, value));
    }));
  }
}

// ---- Storage engine ----

// All stored versions of the key, newest first, wherever they are.
export function versionsOf(s) {
  const own = part => part?.rows.filter(r => r.key === s.key) ?? [];
  const found = [
    ...own(s.memtable).map(v => ({ ...v, place: "mem", where: "the memtable" })),
    ...own(s.frozen).map(v => ({ ...v, place: "frozen", where: "the frozen memtable" })),
    ...s.levels.flatMap(l => l.files.flatMap(f =>
      f.versions.map(v => ({ ...v, place: `file:${f.number}`, file: f.number, level: l.level, where: `${f.number}.ldb in L${l.level}` })))),
  ];
  return found.sort((a, b) => b.seq - a.seq);
}

const versionText = v => v.type === "DEL" ? "deleted" : v.value;

function mark(marks, place) {
  const m = marks[place];
  return m ? { cls: ` ${m.cls}`, badge: m.note && h("em", {}, m.note) } : { cls: "", badge: null };
}

function part(marks, place, title, note, ...body) {
  const m = mark(marks, place);
  return h("div", { class: `part ${place}${m.cls}`, "data-place": place },
    h("div", { class: "title" }, h("b", {}, title), m.badge, h("small", {}, note)), ...body);
}

function rowsOf(p, key, newest) {
  const own = p.rows.filter(r => r.key === key);
  const below = p.rows.filter(r => r.key < key), above = p.rows.filter(r => r.key > key);
  const room = MEMTABLE_ROWS - own.length;
  const tail = above.slice(0, Math.max(room - below.length, Math.floor(room / 2)));
  const top = room > tail.length ? below.slice(tail.length - room) : [];
  const before = p.before + below.length - top.length, after = p.after + above.length - tail.length;
  const row = r => h("li", { class: r.key !== key ? null : r.seq === newest ? "own" : "own old" },
    h("span", {}, r.key), h("span", {}, versionText(r)), h("span", {}, num(r.seq)));
  return h("ol", { class: "rows" },
    h("li", { class: "names" }, h("span", {}, before > 0 ? `Key (${num(before)} more before)` : "Key"), h("span", {}, "Value"), h("span", {}, "Sequence")),
    top.map(row), own.map(row), tail.map(row),
    after > 0 && h("li", { class: "more" }, `${plural(after, "more entry", "more entries")} after`));
}

let lastDrawn = "";

function renderStorage(s, marks, node) {
  const signature = JSON.stringify([s, marks, node?.id]);
  if (signature === lastDrawn) return;
  lastDrawn = signature;
  if (!s) {
    refs.memory.replaceChildren(h("p", { class: "hint" }, `Node ${node?.id} is down, so there is nothing to show. Pick another node above.`));
    refs.disk.replaceChildren();
    return;
  }

  const newest = versionsOf(s)[0]?.seq;
  const mem = s.memtable, frozen = s.frozen, wal = s.wal, w = mark(marks, "wal");
  refs.memory.replaceChildren(
    h("div", { class: "band" }, "Memory"),
    part(marks, "mem", "Memtable", `${bytes(mem.bytes)} of ${bytes(mem.limit)}`, meter(mem.bytes, mem.limit),
      mem.rows.length ? rowsOf(mem, s.key, newest) : h("p", { class: "empty" }, "Empty. New writes land here, sorted by key.")),
    h("div", { class: "side" },
      part(marks, "frozen", "Frozen memtable", frozen ? `${bytes(frozen.bytes)}, ${plural(frozen.entries, "entry", "entries")}` : "",
        h("p", { class: "empty" }, frozen ? "Full, and on its way to L0." : "None. A full memtable waits here while it is written to L0.")),
      part(marks, "cache", "Block cache", `${bytes(s.cache.bytes)} of ${bytes(s.cache.limit)}`, meter(s.cache.bytes, s.cache.limit),
        h("p", { class: "empty" }, "File blocks that were read lately."))));

  const deepest = Math.max(0, ...s.levels.filter(l => l.files.length).map(l => l.level));
  refs.disk.replaceChildren(
    h("div", { class: "band" }, "Disk"),
    h("div", { class: `level${w.cls}`, "data-place": "wal" },
      h("div", { class: "name" }, h("b", {}, "Write-ahead log"), h("small", {}, `${wal.file}.log, ${bytes(wal.bytes)}`)),
      h("div", { class: "files" }, wal.records.length
        ? wal.records.map(r => h("div", { class: `record${r.key === s.key && r.seq >= (newest ?? 0) ? " own" : ""}`, "data-tip": `Sequence ${num(r.seq)}, ${bytes(r.bytes)}` },
          isInternal(r.key) ? "new leader" : r.type === "DEL" ? `${r.key} deleted` : `${r.key} = ${r.value}`, r.count > 2 && ` +${num(r.count - 2)}`))
        : h("span", { class: "empty" }, "Empty"))),
    ...s.levels.slice(0, Math.max(3, Math.min(7, deepest + 1))).map(l => renderLevel(l, s.key, newest, marks, node)));
}

function renderLevel(l, key, newest, marks, node) {
  const m = mark(marks, `level:${l.level}`);
  const [used, limit, note] = l.level === 0
    ? [l.files.length, l.max_files, `${l.files.length} of ${l.max_files} files`]
    : [l.bytes, l.max_bytes, `${bytes(l.bytes)} of ${bytes(l.max_bytes)}`];
  const crowded = l.files.length > MAX_NAMED_FILES;
  const files = l.level === 0 ? l.files.toReversed() : l.files;
  return h("div", { class: `level${m.cls}`, "data-place": `level:${l.level}` },
    h("div", { class: "name", "data-tip": l.level === 0 ? "Memtables as they were written, newest first. Their keys can overlap." : "Sorted by key, no overlaps, outdated versions dropped." },
      h("div", {}, h("b", {}, `L${l.level}`), h("small", {}, note)), m.badge ?? meter(used, limit)),
    h("div", { class: crowded ? "files crowded" : "files" }, files.length ? files.map(f => {
      const fm = mark(marks, `file:${f.number}`);
      const named = !crowded || f.versions.length || fm.cls;
      return h("button", {
        class: `file${named ? "" : " thin"}${f.versions.length ? " has" : ""}${fm.cls}`, "data-place": `file:${f.number}`,
        "data-tip": `${f.number}.ldb, ${bytes(f.bytes)}\nKeys ${rangeText(f)}\nClick to look inside`, "aria-label": `${f.number}.ldb`,
        onclick: () => actions.onFile(node, "engine", `${f.number}.ldb`),
      }, named && [h("span", {}, h("b", {}, `${f.number}.ldb`), fm.badge),
        f.versions.length
          ? h("span", { class: "data" }, f.versions.map((v, i) => [i ? " " : "", h("span", { class: v.seq === newest ? "own" : "own old" }, `${key} = ${versionText(v)}`)]))
          : h("span", { class: "data" }, rangeText(f))]);
    }) : h("span", { class: "empty" }, "Empty")));
}

export const rangeText = f => isInternal(f.smallest) ? `up to ${f.largest}` : `${f.smallest} to ${f.largest}`;

// ---- Movement ----

const calm = matchMedia("(prefers-reduced-motion: reduce)");
const EASE = "cubic-bezier(.5,.05,.2,1)";

function anchor(place) {
  const el = document.querySelector(`#picture [data-place="${CSS.escape(place)}"]`);
  if (!el) return null;
  const target = el.querySelector(".rows .own:not(.old)") ?? el.querySelector(".record.own") ?? el;
  const pic = $("#picture").getBoundingClientRect(), box = target.getBoundingClientRect();
  return [box.left - pic.left + Math.min(box.width / 2, 120), box.top - pic.top + Math.min(box.height / 2, 32)];
}

function curve([ax, ay], [bx, by]) {
  const dx = bx - ax, dy = by - ay;
  return Math.abs(dy) > Math.abs(dx) * 0.7
    ? `M${ax},${ay} C${ax},${ay + dy * 0.6} ${bx},${by - dy * 0.6} ${bx},${by}`
    : `M${ax},${ay} C${ax + dx * 0.5},${ay} ${bx - dx * 0.5},${by} ${bx},${by}`;
}

// Moves a parcel along a curve and draws the way it took behind it.
export async function send(from, to, text = "", ms = 900) {
  const a = anchor(from), b = anchor(to);
  if (!a || !b || calm.matches || document.hidden) return;
  const path = curve(a, b);
  const parcel = h("i", { class: text ? "parcel" : "parcel quiet", style: { "offset-path": `path("${path}")` } }, text);
  $("#picture").append(parcel);
  if (text) drawRoute(path, ms);
  try {
    await parcel.animate([{ offsetDistance: "0%" }, { offsetDistance: "100%" }], { duration: ms, easing: EASE, fill: "forwards" }).finished;
    if (text) await parcel.animate([{ opacity: 1, scale: 1 }, { opacity: 0, scale: 0.85 }], { duration: 160, fill: "forwards" }).finished;
  } finally {
    parcel.remove();
  }
}

async function drawRoute(d, ms) {
  const line = document.createElementNS("http://www.w3.org/2000/svg", "path");
  line.setAttribute("d", d);
  line.setAttribute("pathLength", 1);
  refs.routes.append(line);
  try {
    await line.animate([{ strokeDashoffset: 1 }, { strokeDashoffset: 0 }], { duration: ms, easing: EASE, fill: "forwards" }).finished;
    await line.animate([{ opacity: 1 }, { opacity: 0 }], { duration: 900, delay: 300, fill: "forwards" }).finished;
  } finally {
    line.remove();
  }
}

// Background traffic while no story is on: dots for entries on their way,
// labelled parcels for flushes and merges.
export function animateTraffic(quiet) {
  const lead = leader();
  for (const node of nodes.values()) {
    const commit = node.state?.raft.commit_index ?? 0;
    const moved = node.lastCommit && commit > node.lastCommit;
    node.lastCommit = commit;
    const work = node.engineEvents.filter(ev => ev.ts > (node.animatedUntil ?? Infinity));
    node.animatedUntil = node.engineEvents.at(-1)?.ts ?? 0;
    if (quiet) continue;
    if (moved && node === lead) send("client", `node:${node.id}`);
    else if (moved && lead) send(`log:${lead.id}`, `log:${node.id}`);
    if (node.id !== view.selected) continue;
    if (moved) {
      send(`log:${node.id}`, "wal");
      send("wal", "mem");
    }
    const flush = work.findLast(ev => ev.type === "flush");
    if (flush) send("mem", "level:0", bytes(flush.detail.bytes), 1100);
    const merge = work.findLast(ev => ev.type === "compaction");
    if (merge) send(`level:${merge.detail.from_level}`, `level:${merge.detail.to_level}`, bytes(merge.detail.input_bytes), 1100);
  }
}

export async function setFault(node, change) {
  const { isolated, delay_ms } = node.state.fault;
  await post(`${node.url}/api/fault`, { isolated, delay_ms, ...change });
}
