const POLL_MS = 700;
const HISTORY = 90;
const LOG_COLUMNS = 26;
const LOG_FETCH = 64;

const $ = (sel, root = document) => root.querySelector(sel);

function h(tag, props = {}, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(props ?? {})) {
    if (v == null || v === false) continue;
    if (k === "style") for (const [p, x] of Object.entries(v)) el.style.setProperty(p, x);
    else if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else el.setAttribute(k, v);
  }
  el.append(...flatten(children));
  return el;
}
const flatten = children => children.flat(Infinity).filter(c => c != null && c !== false)
  .map(c => c instanceof Node ? c : String(c));

const num = n => Number(n ?? 0).toLocaleString("en-US");
const plural = (n, one, many = one + "s") => `${num(n)} ${n === 1 ? one : many}`;
const percent = (a, b) => b ? `${(100 * a / b).toFixed(a === b ? 0 : 1)}%` : "–";
function bytes(n) {
  for (const unit of ["B", "KB", "MB"]) {
    if (n < 1024) return `${unit === "B" ? n : n.toFixed(1)} ${unit}`;
    n /= 1024;
  }
  return `${n.toFixed(2)} GB`;
}
const micros = us => us < 1000 ? `${us} µs` : `${(us / 1000).toFixed(us < 10000 ? 2 : 1)} ms`;
const clock = ts => new Date(ts).toLocaleTimeString("en-GB") + "." + String(ts % 1000).padStart(3, "0");
const color = id => `var(--node-${(id - 1) % 5 + 1})`;
const dot = id => h("i", { class: "dot", style: { "--c": color(id) } });

// ---- state ----

const nodes = new Map(); // id -> {id, url, state, error, samples, events, card}
let selected = null;
let tab = "storage";
let filter = "all";
let paused = false;

const live = () => [...nodes.values()].filter(n => n.state);
function leader() {
  return live().filter(n => n.state.raft.state === "Leader")
    .sort((a, b) => b.state.raft.term - a.state.raft.term)[0];
}

async function getJSON(url, options) {
  const res = await fetch(url, { cache: "no-store", signal: AbortSignal.timeout(2500), ...options });
  const body = await res.json();
  if (!res.ok) throw Object.assign(new Error(body.error || `HTTP ${res.status}`), { status: res.status, body });
  return body;
}

async function discover() {
  const self = await getJSON("/api/state?entries=0&log=0");
  const peers = Object.entries(self.debug_peers_hint ?? {});
  for (const [id] of peers.length ? peers : [[self.node_id]]) {
    const own = Number(id) === self.node_id;
    nodes.set(Number(id), {
      id: Number(id), url: own ? location.origin : `http://${self.debug_peers_hint[id]}`,
      state: null, error: null, samples: [], events: [], lastEvent: 0, started: 0,
    });
  }
  selected = self.node_id;
  $("#nodes").replaceChildren(...[...nodes.values()].map(buildCard));
}

async function poll(node) {
  const detailed = node.id === selected;
  const entries = detailed && tab === "memtable" ? 500 : 0;
  const log = detailed && tab === "raft" ? 300 : LOG_FETCH;
  try {
    const st = await getJSON(`${node.url}/api/state?entries=${entries}&log=${log}&since=${node.lastEvent}`);
    if (st.started !== node.started) {
      if (node.started && node.lastEvent) {
        node.lastEvent = 0;
        node.started = st.started;
        node.samples = [];
        addEvent(node, { ts: st.started, type: "boot" });
        return poll(node);
      }
      node.started = st.started;
    }
    collectEvents(node, st);
    collectRate(node, st);
    node.state = st;
    node.error = null;
  } catch (e) {
    if (!node.error) addEvent(node, { ts: Date.now(), type: "unreachable" });
    node.error = e.message;
    node.state = null;
    node.samples.push({ t: Date.now(), rate: 0 });
  }
  node.samples = node.samples.slice(-HISTORY);
}

let arrivals = 0;
function addEvent(node, ev) {
  node.events.push({ ...ev, node: node.id, order: arrivals++ });
}

function collectEvents(node, st) {
  for (const ev of st.events) {
    addEvent(node, ev);
    node.lastEvent = ev.id;
  }
  // Engine event ids start over when the engine is rebuilt from a snapshot.
  const seen = node.engineSeen ?? 0;
  for (const ev of st.engine.events ?? []) {
    if (ev.ts > seen || (ev.ts === seen && ev.id > node.engineId)) {
      addEvent(node, { ts: ev.ts, type: ev.type, engine: true, detail: ev.detail });
      node.engineSeen = ev.ts;
      node.engineId = ev.id;
    }
  }
  node.events = node.events.slice(-400);
}

// Every applied entry adds one bookkeeping key, hence the subtraction.
function collectRate(node, st) {
  const total = st.engine.last_sequence - st.engine.stats.writes;
  const prev = node.prev;
  if (prev && st.now > prev.t && total >= prev.total) {
    node.samples.push({ t: st.now, rate: 1000 * (total - prev.total) / (st.now - prev.t) });
  }
  node.prev = { t: st.now, total };
}

// ---- header ----

function renderHealth() {
  const el = $("#health");
  const lead = leader();
  const down = [...nodes.values()].filter(n => !n.state).map(n => n.id);
  const cut = live().filter(n => n.state.fault.isolated).map(n => n.id);
  const failing = live().find(n => n.state.engine.error);
  const trouble = [];
  if (down.length) trouble.push(`node ${down.join(" and ")} unreachable`);
  if (cut.length) trouble.push(`node ${cut.join(" and ")} cut off`);
  if (failing) trouble.push(`storage error on node ${failing.id}: ${failing.state.engine.error}`);

  const reachable = nodes.size - new Set([...down, ...cut]).size;
  let text, cls;
  if (!lead || reachable * 2 <= nodes.size) {
    text = reachable * 2 <= nodes.size ? "No majority: writes and consistent reads are refused" : "Electing a leader";
    cls = "bad";
  } else {
    text = `Node ${lead.id} leads term ${lead.state.raft.term}`;
    cls = trouble.length ? "warn" : "good";
  }
  el.className = cls;
  el.textContent = [text, ...trouble].join(" · ");
}

// ---- node cards ----

function buildCard(node) {
  const refs = {
    role: h("span", { class: "role" }),
    term: h("dd"), commit: h("dd"), applied: h("dd"),
    link: h("p", { class: "link" }),
    rate: h("span", { class: "rate" }),
    spark: document.createElementNS("http://www.w3.org/2000/svg", "svg"),
    cut: h("button", { onclick: () => setFault(node, { isolated: !node.state?.fault.isolated }) }),
    delay: h("select", { onchange: e => setFault(node, { delay_ms: Number(e.target.value) }) },
      [0, 20, 100, 300].map(ms => h("option", { value: ms }, ms ? `${ms} ms` : "none"))),
  };
  refs.spark.setAttribute("viewBox", `0 0 ${HISTORY - 1} 40`);
  refs.spark.setAttribute("preserveAspectRatio", "none");
  const spark = h("div", { class: "spark" }, refs.spark, refs.rate);
  spark.addEventListener("pointermove", e => {
    const box = spark.getBoundingClientRect();
    const i = Math.round((e.clientX - box.left) / box.width * (HISTORY - 1)) - (HISTORY - node.samples.length);
    const s = node.samples[i];
    if (s) spark.dataset.tip = `${clock(s.t).slice(0, 8)}\n${num(Math.round(s.rate))} writes/s`;
    else delete spark.dataset.tip;
  });

  node.refs = refs;
  node.card = h("article", { class: "node" },
    h("div", { class: "top" }, dot(node.id),
      h("button", { class: "name", onclick: () => { selected = node.id; refresh(); } }, `Node ${node.id}`), refs.role),
    h("dl", {},
      h("div", {}, h("dt", {}, "Term"), refs.term),
      h("div", {}, h("dt", {}, "Committed"), refs.commit),
      h("div", {}, h("dt", {}, "Applied"), refs.applied)),
    refs.link, spark,
    h("div", { class: "controls" }, refs.cut, h("label", {}, "Delay", refs.delay)));
  return node.card;
}

function describeLink(node, lead) {
  const st = node.state;
  if (!st) return ["The process isn't answering", "bad"];
  if (st.fault.isolated) return ["Cut off from the other nodes", "bad"];
  if (st.raft.state === "Leader") {
    return node === lead ? ["Replicating to the others", "dim"] : ["Deposed, doesn't know it yet", "warn"];
  }
  if (!lead) return ["No leader in sight", "warn"];
  const [text, cls] = lagOf(node, lead);
  return [`Follows node ${st.raft.leader_id || "?"}, ${text}`, cls];
}

function lagOf(node, lead) {
  const p = lead?.state.raft.peer_progress?.[node.id];
  if (!node.state) return ["down", "bad"];
  if (!p || node === lead) return ["", "dim"];
  if (p.snapshotting) return ["receiving a snapshot", "warn"];
  if (!p.reachable) return ["leader can't reach it", "bad"];
  const lag = lead.state.raft.last_log_index - p.match_index;
  if (lag <= 0) return ["in sync", "good"];
  return [`${plural(lag, "entry", "entries")} behind`, lag > 200 ? "warn" : "dim"];
}

function renderCards() {
  const lead = leader();
  const peak = Math.max(10, ...[...nodes.values()].flatMap(n => n.samples.map(s => s.rate)));
  for (const node of nodes.values()) {
    const { refs, state: st } = node;
    node.card.className = `node${node.id === selected ? " selected" : ""}${st ? "" : " off"}`;
    refs.role.className = `role ${st ? st.raft.state : "down"}`;
    refs.role.textContent = !st ? "Unreachable" : st.raft.state === "PreCandidate" ? "Pre-candidate" : st.raft.state;
    refs.term.textContent = st ? num(st.raft.term) : "–";
    refs.commit.textContent = st ? num(st.raft.commit_index) : "–";
    refs.applied.textContent = st ? num(st.fsm_applied) : "–";
    const [text, cls] = describeLink(node, lead);
    refs.link.textContent = text;
    refs.link.className = `link ${cls}`;
    refs.cut.textContent = st?.fault.isolated ? "Reconnect" : "Cut network";
    refs.cut.disabled = refs.delay.disabled = !st;
    if (st && document.activeElement !== refs.delay) refs.delay.value = st.fault.delay_ms;

    const last = node.samples.at(-1)?.rate ?? 0;
    refs.rate.textContent = `${num(Math.round(last))} writes/s`;
    const offset = HISTORY - node.samples.length;
    const points = node.samples.map((s, i) => `${offset + i},${(38 - 36 * s.rate / peak).toFixed(1)}`);
    refs.spark.innerHTML = points.length < 2 ? "" :
      `<path d="M${points[0].split(",")[0]},38 L${points.join(" L")} L${HISTORY - 1},38 Z" style="fill:${color(node.id)};opacity:.12"/>` +
      `<path d="M${points.join(" L")}" style="fill:none;stroke:${color(node.id)};stroke-width:2;stroke-linejoin:round" vector-effect="non-scaling-stroke"/>`;
  }
}

async function setFault(node, change) {
  const { isolated, delay_ms } = node.state.fault;
  try {
    await getJSON(`${node.url}/api/fault`, { method: "POST", body: JSON.stringify({ isolated, delay_ms, ...change }) });
  } catch (e) {
    showResult(h("p", { class: "bad" }, `Couldn't change node ${node.id}: ${e.message}`));
  }
  refresh();
}

// ---- replicated log ----

// Keys starting with a zero byte are the server's own. The only one holds the
// applied index as a big-endian number.
const isInternal = key => key.startsWith("\0");
const showKey = key => isInternal(key) ? "(internal: applied index)" : key;
const showValue = e => isInternal(e.key) ? num([...e.value].reduce((n, c) => n * 256 + c.charCodeAt(0), 0)) : e.value ?? "";

const describeOp = o => isInternal(o.key) ? `applied index = ${showValue(o)}` : o.op === "PUT"
  ? `PUT ${o.key} = ${o.value ?? ""}${o.value_truncated ? `… (${bytes(o.value_len)})` : ""}` : `${o.op} ${o.key}`;

function describeEntry(e) {
  if (e.noop) return "no-op a new leader starts its term with";
  const more = e.op_count - (e.ops?.length ?? 0);
  return (e.ops ?? []).map(describeOp).join("\n") + (more > 0 ? `\nand ${num(more)} more` : "");
}

function renderLog() {
  const lead = leader();
  // Centered on the commit point, which is where logs diverge.
  const longest = Math.max(1, ...live().map(n => n.state.raft.last_log_index));
  const commit = Math.max(1, ...live().map(n => n.state.raft.commit_index));
  const last = Math.min(longest, commit + LOG_COLUMNS / 2);
  const first = Math.max(1, last - LOG_COLUMNS + 1);
  const grid = $("#log");
  grid.style.gridTemplateColumns = `84px repeat(${LOG_COLUMNS}, minmax(22px, 1fr)) 200px`;

  const cells = [h("span")];
  for (let i = first; i < first + LOG_COLUMNS; i++) {
    cells.push(h("span", { class: "idx" }, (i === first || i % 5 === 0) && i <= last ? num(i) : ""));
  }
  cells.push(h("span"));

  for (const node of nodes.values()) {
    cells.push(h("span", { class: "who" }, dot(node.id), `Node ${node.id}`));
    const raft = node.state?.raft;
    const byIndex = new Map((node.state?.raft_log_decoded ?? []).map(e => [e.index, e]));
    for (let i = first; i < first + LOG_COLUMNS; i++) {
      const e = byIndex.get(i);
      if (e) {
        const state = i <= node.state.fsm_applied ? "applied" : i <= raft.commit_index ? "committed" : "pending";
        const label = { applied: "applied", committed: "committed, not applied yet", pending: "not committed" }[state];
        cells.push(h("span", { class: `cell ${state}`, "data-tip": `#${num(i)}, term ${e.term}, ${label}\n${describeEntry(e)}` }, e.term));
      } else if (raft && i < raft.first_log_index) {
        cells.push(h("span", { class: "cell compacted", "data-tip": `#${num(i)} was compacted, the snapshot at #${num(raft.snapshot_index)} covers it` }));
      } else {
        cells.push(h("span", { class: "cell missing" }));
      }
    }
    const [text, cls] = node === lead ? ["leader", "dim"] : lagOf(node, lead);
    const hidden = (raft?.last_log_index ?? 0) - last;
    cells.push(h("span", { class: `lag ${cls}` }, hidden > 0 ? `+${num(hidden)} more, ` : "", text));
  }
  grid.replaceChildren(...cells);
}

// ---- operations ----

function showResult(...content) { $("#result").replaceChildren(...flatten(content)); }

async function onLeader(path, body, timeout = 8000) {
  let url = (leader() ?? live()[0])?.url;
  if (!url) throw new Error("no node is reachable");
  for (let attempt = 0; ; attempt++) {
    try {
      return await getJSON(url + path, { method: "POST", body: JSON.stringify(body), signal: AbortSignal.timeout(timeout) });
    } catch (e) {
      if (e.status !== 409 || attempt === 3) throw e;
      if (e.body.leader_debug) url = `http://${e.body.leader_debug}`;
      else await new Promise(r => setTimeout(r, 300));
    }
  }
}

function traceView(trace, via) {
  const total = Math.max(1, ...trace.steps.map(s => s.us));
  const text = s => ({
    received: `Node ${via} received the request`,
    batched: `Packed into one log entry with ${trace.batch === 1 ? "no other writes" : plural(trace.batch - 1, "other write")}`,
    appended: `Synced to node ${via}'s log as #${num(trace.index)}`,
    acked: `Node ${s.node} has it on disk`,
    commit: "A majority has it: committed",
    applied: `Applied to node ${via}'s storage engine, client answered`,
    leadership_confirmed: "A majority confirmed the leader is still the leader",
    engine_read: "Read from the storage engine",
  })[s.name] ?? s.name;
  return h("div", { class: "trace" }, trace.steps.map(s => [
    h("span", {}, text(s)),
    h("span", { class: "track" }, h("i", { style: { left: `${100 * s.us / total}%`, "--c": color(s.node || via) } })),
    h("span", { class: "us" }, micros(s.us)),
  ]));
}

function pathView(path) {
  const answers = {
    miss: "no", hit: "found it", tombstone: "found a delete marker", out_of_range: "key outside its range",
    bloom_skip: "bloom filter says no", bloom_false_positive: "bloom filter said maybe, but no",
    no_file_covers_key: "no file covers the key", error: "read error",
  };
  const place = s => ({ memtable: "Memtable", immutable: "Frozen memtable" })[s.where] ?? (s.file ? `${s.where} file ${s.file}` : s.where);
  const steps = path.steps.length > 12
    ? [...path.steps.slice(0, 5), { skipped: path.steps.length - 10 }, ...path.steps.slice(-5)] : path.steps;
  return h("ol", { class: "path" }, steps.map(s =>
    h("li", {}, s.skipped ? `${s.skipped} more` : `${place(s)}: ${answers[s.result]}`)));
}

$("#op").addEventListener("submit", async e => {
  e.preventDefault();
  const op = e.submitter?.value ?? "put";
  const { key, value } = Object.fromEntries(new FormData(e.target));
  try {
    const r = await onLeader("/api/op", { op, key, value });
    if (op === "get") {
      showResult(
        h("p", { class: "answer" }, r.found ? `${key} = ${r.value}` : `${key} doesn't exist`),
        traceView(r.trace, r.node),
        h("h3", {}, "Where the storage engine looked"), pathView(r.path));
    } else {
      const total = r.trace.steps.find(s => s.name === "applied")?.us ?? 0;
      showResult(
        h("p", { class: "answer" }, `${op === "put" ? `Stored ${key}` : `Deleted ${key}`} in ${micros(total)}`),
        traceView(r.trace, r.node));
    }
  } catch (err) {
    showResult(h("p", { class: "bad" }, `The cluster refused: ${err.message}`));
  }
  refresh();
});

$("#load").addEventListener("submit", async e => {
  e.preventDefault();
  const f = e.target.elements;
  f.go.disabled = true;
  showResult(h("p", {}, `Writing ${num(f.n.value)} keys. Watch the nodes and the storage levels below.`));
  try {
    const r = await onLeader("/api/load",
      { n: Number(f.n.value), value_size: Number(f.size.value), key_space: Number(f.keys.value) }, 180000);
    showResult(
      h("p", { class: "answer" }, `${num(r.written)} writes in ${(r.duration_ms / 1000).toFixed(1)} s, ${num(r.ops_per_sec)} per second`),
      r.failed > 0 && h("p", { class: "bad" }, `${num(r.failed)} failed: ${r.error}`));
  } catch (err) {
    showResult(h("p", { class: "bad" }, `Load stopped: ${err.message}`));
  }
  f.go.disabled = false;
});

// ---- timeline ----

const sentences = {
  boot: () => ["", "process started"],
  unreachable: () => ["", "stopped answering"],
  pre_vote: () => ["Heard from no leader", ", asking the others whether it could win an election"],
  election: e => ["Started an election", ` for term ${e.term}`],
  vote_granted: e => ["", `voted for node ${e.peer} in term ${e.term}`],
  vote_received: e => ["", `got node ${e.peer}'s vote`],
  leader: e => ["Became the leader", ` of term ${e.term}`],
  step_down: e => ["Stepped down", `: ${e.note}`],
  following: e => ["", `follows node ${e.peer} in term ${e.term}`],
  truncate: e => ["Repaired its log", ` from #${num(e.index)}: ${e.note}`],
  snapshot: e => ["Took a snapshot", ` at #${num(e.index)} (${e.note})`],
  snapshot_sent: e => ["Sent a snapshot", ` to node ${e.peer}, which was too far behind for the log`],
  snapshot_installed: e => ["Installed a snapshot", ` of ${e.note} at #${num(e.index)} from node ${e.peer}`],
  peer_down: e => ["", `can't reach node ${e.peer}`],
  peer_up: e => ["", `reached node ${e.peer} again`],
  restore: e => ["Rebuilt its storage", ` from the snapshot at #${num(e.index)}`],
  fault: e => ["Network", `: ${e.note}`],
  load: e => ["Load", `: ${e.note}`],
  failed: e => ["Stopped", `: ${e.note}`],
  rotate: ({ detail: d }) => ["Memtable full", ` with ${plural(d.entries, "entry", "entries")}, froze it and switched to ${d.new_log}.log`],
  flush: ({ detail: d }) => ["Flushed", ` the memtable to L0 as ${d.file}.ldb (${bytes(d.bytes)}, ${d.ms} ms)`],
  compaction: ({ detail: d }) => ["Compacted", ` L${d.from_level} into L${d.to_level}: ${plural(d.inputs.length, "file")} to ${d.outputs.length}, `
    + `${bytes(d.input_bytes)} to ${bytes(d.output_bytes)}, dropped ${plural(d.dropped_entries, "outdated entry", "outdated entries")} (${d.ms} ms)`],
  stall: ({ detail: d }) => ["Writes stalled", `: ${d.reason}`],
  error: ({ detail: d }) => ["Storage error", `: ${d.error}`],
};

function renderEvents() {
  const all = [...nodes.values()].flatMap(n => n.events)
    .filter(e => filter === "all" || (filter === "engine") === !!e.engine)
    .sort((a, b) => b.ts - a.ts || b.order - a.order).slice(0, 150);
  $("#events").replaceChildren(...(all.length ? all.map(e => {
    const [key, rest] = sentences[e.type]?.(e) ?? [e.type, ` ${e.note ?? ""}`];
    return h("li", {}, h("time", {}, clock(e.ts)),
      h("span", { class: "who" }, dot(e.node), `Node ${e.node}`),
      h("span", {}, key && h("span", { class: "key" }, key), rest));
  }) : [h("p", { class: "hint" }, "Nothing yet.")]));
}

// ---- inside one node ----

const meter = (value, max) => h("div", { class: "meter" }, h("i", { style: { width: `${Math.min(100, 100 * value / max)}%` } }));

function level(title, note, content, value, max, caption) {
  return h("div", { class: "level" }, h("div", {}, title, h("small", {}, note)), content,
    h("div", {}, max ? meter(value, max) : null, h("small", {}, caption)));
}

const knownFiles = new Map(); // "node/file" -> first seen

function fileButton(node, f) {
  const id = `${node.id}/${f.number}`;
  if (!knownFiles.has(id)) knownFiles.set(id, Date.now());
  return h("button", {
    class: Date.now() - knownFiles.get(id) < 4000 && "new",
    style: { "flex-grow": Math.max(1, Math.round(f.size_bytes / 65536)) },
    "data-tip": `${f.number}.ldb, ${bytes(f.size_bytes)}\n${showKey(f.smallest_key)}\nto ${showKey(f.largest_key)}`,
    onclick: () => openFile(node, "engine", `${f.number}.ldb`),
  }, f.number);
}

function storageView(node) {
  const e = node.state.engine, s = e.stats;
  const mem = e.memtable, imm = e.immutable_memtable;
  const deepest = Math.max(1, ...e.levels.filter(l => l.files.length).map(l => l.level));
  const rows = [
    level("Memtable", `backed by ${e.active_wal_file}.log`,
      h("span", {}, plural(mem.entry_count, "entry", "entries")),
      mem.memory_bytes, e.write_buffer_size, `${bytes(mem.memory_bytes)} of ${bytes(e.write_buffer_size)}, then it is flushed`),
    level("Frozen memtable", imm ? `backed by ${e.imm_wal_file}.log` : "",
      imm ? h("span", {}, `${plural(imm.entry_count, "entry", "entries")}, being written to L0`) : h("span", { class: "dim" }, "none"), 0, 0, ""),
    ...e.levels.slice(0, deepest + 1).map(l => {
      const files = l.files.length ? h("div", { class: "files" }, l.files.map(f => fileButton(node, f))) : h("span", { class: "dim" }, "empty");
      return l.level === 0
        ? level("L0", "straight from memory, ranges overlap", files, l.files.length, l.compaction_trigger_files,
          `${plural(l.files.length, "file")}, merged into L1 at ${l.compaction_trigger_files}`)
        : level(`L${l.level}`, "sorted, no overlap", files, l.total_bytes, l.max_bytes,
          `${bytes(l.total_bytes)} of ${bytes(l.max_bytes)}`);
    }),
  ];
  const stat = (name, value, note) => h("div", {}, h("dt", {}, name), h("dd", {}, value), note && h("small", {}, note));
  const cache = e.block_cache;
  return h("div", {}, h("div", {}, rows), h("dl", { class: "stats" },
    stat("Background work", e.background),
    stat("Flushes / compactions", `${num(s.memtable_flushes)} / ${num(s.major_compactions)}`),
    stat("Write amplification", s.user_bytes ? `${(s.table_bytes_written / s.user_bytes).toFixed(1)}×` : "–",
      `${bytes(s.table_bytes_written)} of tables for ${bytes(s.user_bytes)} of writes`),
    stat("Write stalls", num(s.write_stalls)),
    stat("Bloom filter", percent(s.bloom_skips, s.bloom_checks), `of ${plural(s.bloom_checks, "table lookup")} skipped`),
    stat("Block cache hits", percent(cache.hits, cache.hits + cache.misses), `${bytes(cache.used_bytes)} of ${bytes(cache.capacity_bytes)} used`)));
}

function table(columns, rows, tall = true) {
  return h("div", { class: `scroll${tall ? " tall" : ""}` }, h("table", {},
    h("thead", {}, h("tr", {}, columns.map(c => h("th", { class: c.startsWith("#") && "num" }, c.replace("#", ""))))),
    h("tbody", {}, rows.map(r => h("tr", {}, r.map((c, i) => h("td", { class: columns[i].startsWith("#") && "num" }, c)))))));
}

function logTable(entries, commit) {
  return table(["#Index", "#Term", "Operations", "#Size", ...(commit == null ? [] : ["State"])],
    entries.toReversed().map(e => [num(e.index), e.term, e.noop ? "no-op" : describeEntry(e).replaceAll("\n", ", "), bytes(e.bytes),
      ...(commit == null ? [] : [e.index <= commit ? "committed" : h("span", { class: "warn" }, "not committed")])]));
}

function raftView(node) {
  const { raft, raft_log_decoded: log, snapshot_threshold } = node.state;
  return h("div", {}, h("p", { class: "hint" },
    `The log holds #${num(raft.first_log_index)} to #${num(raft.last_log_index)}. `
    + `${raft.snapshot_index ? `The last snapshot is at #${num(raft.snapshot_index)}, and the` : "The"} next one is due after ${num(snapshot_threshold)} more applied entries `
    + `(${num(Math.max(0, raft.last_applied - raft.snapshot_index))} so far). Showing the newest ${num(log.length)}.`),
    logTable(log, raft.commit_index));
}

const entryRows = entries => entries.map(e => [showKey(e.key), num(e.seq), e.type === "PUT" ? "put" : "delete",
  e.type === "PUT" ? showValue(e) + (e.value_truncated ? `… (${bytes(e.value_len)})` : "") : ""]);
const entryColumns = ["Key", "#Sequence", "Type", "Value"];

function memtableView(node) {
  const { memtable: mem, immutable_memtable: imm } = node.state.engine;
  const part = m => [h("p", { class: "hint" },
    `${plural(m.entry_count, "entry", "entries")}, newest version of a key first, at most three versions of each.${m.entries_capped ? ` Showing the first ${num(m.entries.length)}.` : ""}`),
    table(entryColumns, entryRows(m.entries))];
  return h("div", {}, part(mem), imm && [h("h3", {}, "Frozen memtable"), part(imm)]);
}

function filesView(node) {
  const what = f => f.dir === "raft"
    ? ({ "log.bin": "Raft log", "meta.bin": "term, vote and compaction markers", "snapshot.bin": "latest snapshot" })[f.name]
    : f.name.endsWith(".ldb") ? "sorted table" : f.name.endsWith(".log") ? "write-ahead log"
    : ({ CURRENT: "names the live manifest", LOCK: "keeps a second process out" })[f.name] ?? "history of which tables are live";
  return table(["File", "Contents", "#Size"], node.state.disk.map(f => [
    h("button", { onclick: () => openFile(node, f.dir, f.name) }, `${f.dir}/${f.name}`), what(f) ?? "", bytes(f.size)]));
}

const views = { storage: storageView, raft: raftView, memtable: memtableView, files: filesView };

function renderDetail() {
  const node = nodes.get(selected);
  $("#inside").textContent = `node ${selected}`;
  const host = $("#detail");
  if (!node?.state) {
    host.replaceChildren(h("p", { class: "hint" }, "This node isn't answering. Pick another one above."));
    return;
  }
  const scrolled = $(".tall", host)?.scrollTop ?? 0;
  if (scrolled > 0 && tab !== "storage") return; // don't yank the table away from a reader
  host.replaceChildren(views[tab](node));
}

// ---- file viewer ----

async function openFile(node, dir, name) {
  const dialog = $("#file");
  $("h2", dialog).textContent = `${dir}/${name} on node ${node.id}`;
  const body = $(".body", dialog);
  body.replaceChildren(h("p", { class: "hint" }, "Decoding…"));
  if (!dialog.open) dialog.showModal();
  try {
    const { kind, data } = await getJSON(`${node.url}/api/file?dir=${dir}&name=${encodeURIComponent(name)}`,
      { signal: AbortSignal.timeout(20000) });
    body.replaceChildren(...flatten(fileViews[kind](data)));
  } catch (e) {
    body.replaceChildren(h("p", { class: "bad" }, `Couldn't decode it: ${e.message}. Compaction may have just deleted it.`));
  }
}

const stats = pairs => h("dl", { class: "stats" }, pairs.map(([k, v]) => h("div", {}, h("dt", {}, k), h("dd", {}, v))));

const fileViews = {
  sstable: d => [
    stats([["Size", bytes(d.file_size)], ["Entries", num(d.entry_count)], ["Data blocks", num(d.block_count)],
      ["Bloom filter", d.bloom.bits ? `${bytes(d.bloom.size_bytes)}, ${d.bloom.hash_probes_k} probes` : "none"],
      ["False positives, estimated", d.bloom.bits ? `${(100 * d.bloom.est_false_positive_rate).toFixed(2)}%` : "–"]]),
    h("h3", {}, "Data blocks"),
    table(["#Offset", "#Size", "#Entries", "First key", "Last key"],
      d.blocks.map(b => [num(b.offset), bytes(b.size), num(b.entries), showKey(b.first_key), showKey(b.last_key)]), false),
    h("h3", {}, d.entries_capped ? `First ${num(d.entries.length)} entries` : "Entries"),
    table(entryColumns, entryRows(d.entries), false)],
  wal: d => [
    stats([["Size", bytes(d.file_size)], ["Write batches", num(d.record_count)]]),
    d.records_capped && h("p", { class: "hint" }, `Showing the first ${num(d.records.length)}.`),
    table(["#First sequence", "#Operations", "#Size", "Contents"], d.records.map(r => r.unparseable
      ? ["", "", bytes(r.bytes), "unreadable"]
      : [num(r.seq), r.op_count, bytes(r.bytes), r.ops.slice(0, 20).map(describeOp).join(", ") + (r.ops.length > 20 ? ", …" : "")]), false)],
  manifest: d => [
    h("p", { class: "hint" }, "Each record changes the set of live tables. The first one lists all that were live when this manifest was started."),
    table(["#Record", "Log boundary", "Added", "Removed"], d.edits.map((e, i) => [i, `${e.log_number}.log`,
      (e.added_files ?? []).map(f => `L${f.level}/${f.number} (${bytes(f.size_bytes)})`).join(", "),
      (e.deleted_files ?? []).map(f => `L${f.level}/${f.number}`).join(", ")]), false)],
  current: d => [stats([["Live manifest", d.content]])],
  lock: () => [h("p", { class: "hint" }, "An empty file. The running node holds a lock on it so that no second process opens the same data.")],
  raft_meta: d => [stats([["Term", num(d.term)], ["Voted for", d.voted_for ? `node ${d.voted_for}` : "nobody"],
    ["Log compacted through", d.snapshot_index ? `#${num(d.snapshot_index)}, term ${d.snapshot_term}` : "nothing yet"]])],
  raft_log: d => [stats([["Entries", num(d.entry_count)]]),
    d.entries_capped && h("p", { class: "hint" }, `Showing the newest ${num(d.entries.length)}.`), logTable(d.entries)],
  raft_snapshot: d => [stats([["Covers through", `#${num(d.applied_index)}`], ["Keys", num(d.pair_count)], ["Size", bytes(d.total_bytes)]]),
    h("h3", {}, `First ${num(d.sample_pairs.length)} keys`),
    table(["Key", "Value"], d.sample_pairs.map(p => [p.key, p.value]), false)],
};

const dialog = $("#file");
dialog.addEventListener("click", e => {
  if (e.target === dialog || e.target.closest("[data-close]")) dialog.close();
});

// ---- controls ----

$("#tabs").addEventListener("click", e => {
  const b = e.target.closest("[data-tab]");
  if (!b) return;
  tab = b.dataset.tab;
  for (const x of $("#tabs").children) x.setAttribute("aria-selected", x === b);
  $("#detail").replaceChildren();
  refresh();
});

$(".timeline .filter").addEventListener("click", e => {
  const b = e.target.closest("[data-filter]");
  if (!b) return;
  filter = b.dataset.filter;
  for (const x of b.parentElement.children) x.setAttribute("aria-pressed", x === b);
  renderEvents();
});

$("#pause").addEventListener("click", e => {
  paused = !paused;
  e.target.textContent = paused ? "Resume" : "Pause";
  e.target.setAttribute("aria-pressed", paused);
});

const tip = $("#tip");
document.addEventListener("pointermove", e => {
  const text = e.target.closest?.("[data-tip]")?.dataset.tip;
  tip.hidden = !text;
  if (!text) return;
  tip.textContent = text;
  const { width, height } = tip.getBoundingClientRect();
  tip.style.left = `${Math.min(e.clientX + 14, innerWidth - width - 8)}px`;
  tip.style.top = `${e.clientY + 18 + height > innerHeight ? e.clientY - height - 10 : e.clientY + 18}px`;
});

// ---- loop ----

function render() {
  renderHealth();
  renderCards();
  renderLog();
  renderEvents();
  renderDetail();
}

let running = null;
function refresh() {
  running ??= Promise.all([...nodes.values()].map(poll)).then(render).finally(() => { running = null; });
  return running;
}

try {
  await discover();
  for (;;) {
    if (!paused && !document.hidden) await refresh();
    await new Promise(r => setTimeout(r, POLL_MS));
  }
} catch (e) {
  $("#health").className = "bad";
  $("#health").textContent = `Can't reach this node: ${e.message}`;
}
