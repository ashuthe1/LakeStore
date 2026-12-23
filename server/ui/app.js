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
  buildMap();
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
      if (node.state) (node.work ??= []).push(ev);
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

const list = ids => ids.length > 1 ? `Nodes ${ids.slice(0, -1).join(", ")} and ${ids.at(-1)} are` : `Node ${ids[0]} is`;

function renderHealth() {
  const el = $("#health");
  const lead = leader();
  const down = [...nodes.values()].filter(n => !n.state).map(n => n.id);
  const cut = live().filter(n => n.state.fault.isolated).map(n => n.id);
  const failing = live().find(n => n.state.engine.error);
  const connected = nodes.size - down.length - cut.length;

  const text = [`${nodes.size - down.length} of ${nodes.size} nodes up.`];
  let cls = "good";
  if (connected * 2 <= nodes.size) {
    text.push("No majority, so there is no leader and requests are refused.");
    cls = "bad";
  } else if (lead) {
    text.push(`Node ${lead.id} is the leader.`);
    if (down.length || cut.length) cls = "warn";
  } else {
    text.push("Electing a leader.");
    cls = "warn";
  }
  if (down.length) text.push(`${list(down)} down.`);
  if (cut.length) text.push(`${list(cut)} cut off.`);
  if (failing) {
    text.push(`Storage error on node ${failing.id}: ${failing.state.engine.error}`);
    cls = "bad";
  }
  el.className = cls;
  el.textContent = text.join(" ");
}

// ---- flow map ----

const COLUMNS = [
  ["log", "Raft log", "every write, in order, on disk"],
  ["commit", "Committed", "a majority has it"],
  ["memory", "Memtable", "applied, sorted in memory"],
  ["l0", "L0 files", "full memtables, written to disk"],
  ["deep", "L1 and deeper", "merged, old versions dropped"],
];
const client = {};

function buildMap() {
  client.rate = h("span", { class: "rate" });
  client.spark = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  client.spark.setAttribute("viewBox", `0 0 ${HISTORY - 1} 22`);
  client.spark.setAttribute("preserveAspectRatio", "none");
  client.box = h("div", { class: "client stage" }, "Clients ", client.rate, client.spark);
  $("#map").replaceChildren(client.box,
    ...COLUMNS.map(([, title, note]) => h("div", { class: "column" }, h("b", {}, title), h("small", {}, note))),
    ...[...nodes.values()].map(buildLane));
}

function buildLane(node) {
  const refs = node.refs = {
    light: h("i", { class: "light" }), role: h("span", { class: "role" }), status: h("div", { class: "status" }),
    cut: h("button", { onclick: () => setFault(node, { isolated: !node.state?.fault.isolated }) }),
    delay: h("select", { onchange: e => setFault(node, { delay_ms: Number(e.target.value) }) },
      [0, 20, 100, 300].map(ms => h("option", { value: ms }, ms ? `${ms} ms` : "none"))),
  };
  node.stages = {
    node: h("div", { class: "stage node" },
      h("div", { class: "top" }, refs.light,
        h("button", { class: "name", title: "Look inside", onclick: () => { selected = node.id; refresh(); } }, `Node ${node.id}`), refs.role),
      refs.status,
      h("div", { class: "controls" }, refs.cut, h("label", {}, "Delay", refs.delay))),
  };
  for (const [name] of COLUMNS) node.stages[name] = h("div", { class: "stage" });
  node.lane = h("div", { class: "lane" }, Object.values(node.stages));
  return node.lane;
}

// The state as the code names it, and what it means right now.
function describeNode(node) {
  const st = node.state;
  if (!st) return ["Down", "The process isn't answering", "bad"];
  const role = { PreCandidate: "Candidate" }[st.raft.state] ?? st.raft.state;
  if (st.fault.isolated) return [role, "Up, but cut off from the others", "warn"];
  if (role === "Leader") return [role, "Up, takes all requests", "good"];
  if (role === "Candidate") return [role, "Up, asking for votes", "warn"];
  return [role, st.raft.leader_id ? `Up, follows node ${st.raft.leader_id}` : "Up, waiting for a leader", st.raft.leader_id ? "good" : "warn"];
}

function lagOf(node, lead) {
  const p = lead?.state.raft.peer_progress?.[node.id];
  if (!node.state) return ["down", "bad"];
  if (!p || node === lead) return ["", "dim"];
  if (p.snapshotting) return ["receiving a snapshot", "warn"];
  if (!p.reachable) return ["leader can't reach it", "warn"];
  const lag = lead.state.raft.last_log_index - p.match_index;
  if (lag <= 0) return ["in sync", "good"];
  return [`${plural(lag, "entry", "entries")} behind`, lag > 200 ? "warn" : "dim"];
}

function renderMap() {
  const lead = leader();
  for (const node of nodes.values()) {
    const { refs, state: st, stages } = node;
    const [role, status, cls] = describeNode(node);
    node.lane.className = `lane${node === lead ? " leader" : ""}${node.id === selected ? " selected" : ""}${st ? "" : " off"}`;
    refs.light.className = `light ${cls}`;
    refs.role.className = `role ${role}`;
    refs.role.textContent = role;
    refs.status.className = `status ${cls === "good" ? "dim" : cls}`;
    refs.status.textContent = status;
    refs.cut.textContent = st?.fault.isolated ? "Reconnect" : "Cut network";
    refs.cut.disabled = refs.delay.disabled = !st;
    if (st && document.activeElement !== refs.delay) refs.delay.value = st.fault.delay_ms;
    if (!st) {
      for (const [name] of COLUMNS) stages[name].replaceChildren(h("b", {}, "–"));
      continue;
    }

    const { raft, engine } = st;
    const pending = raft.last_log_index - raft.commit_index;
    const [lag, lagCls] = lagOf(node, lead);
    fill(stages.log, `#${num(raft.last_log_index)}`,
      node === lead ? (pending ? `${num(pending)} not committed yet` : "all committed") : h("span", { class: lagCls === "warn" ? "warn" : null }, lag));
    fill(stages.commit, `#${num(raft.commit_index)}`, `term ${raft.term}`);
    const mem = engine.memtable, l0 = engine.levels[0], deep = engine.levels.slice(1).filter(l => l.files.length);
    fill(stages.memory, `#${num(st.fsm_applied)}`, meter(mem.memory_bytes, engine.write_buffer_size),
      `${bytes(mem.memory_bytes)} of ${bytes(engine.write_buffer_size)}`);
    fill(stages.l0, plural(l0.files.length, "file"), meter(l0.files.length, l0.compaction_trigger_files), `merged at ${l0.compaction_trigger_files}`);
    fill(stages.deep, plural(deep.reduce((n, l) => n + l.files.length, 0), "file"),
      deep.length ? `${bytes(deep.reduce((n, l) => n + l.total_bytes, 0))}, down to L${deep.at(-1).level}` : "empty");
  }
  renderRate(lead);
}

function fill(stage, value, ...notes) {
  stage.replaceChildren(h("b", {}, value), ...notes.map(n => n instanceof Element && n.className === "meter" ? n : h("small", {}, n)));
}

function renderRate(lead) {
  const samples = (lead ?? live()[0])?.samples ?? [];
  const peak = Math.max(10, ...samples.map(s => s.rate));
  client.rate.textContent = `${num(Math.round(samples.at(-1)?.rate ?? 0))} writes/s`;
  const offset = HISTORY - samples.length;
  const points = samples.map((s, i) => `${offset + i},${(21 - 19 * s.rate / peak).toFixed(1)}`);
  client.spark.innerHTML = points.length < 2 ? "" : `<path d="M${points.join(" L")}" vector-effect="non-scaling-stroke"/>`;
}

async function setFault(node, change) {
  const { isolated, delay_ms } = node.state.fault;
  try {
    await getJSON(`${node.url}/api/fault`, { method: "POST", body: JSON.stringify({ isolated, delay_ms, ...change }) });
  } catch (e) {
    say(h("p", { class: "bad" }, `Couldn't change node ${node.id}: ${e.message}`));
  }
  refresh();
}

// ---- moving things on the map ----

const calm = matchMedia("(prefers-reduced-motion: reduce)");
const stageOf = place => place === "client" ? client.box : nodes.get(place[0])?.stages[place[1]];

function center(el) {
  const map = $("#map").getBoundingClientRect(), box = el.getBoundingClientRect();
  return [box.left - map.left + box.width / 2, box.top - map.top + Math.min(box.height / 2, 38)];
}

function send(from, to, { quiet = false, ms = 650 } = {}) {
  const a = stageOf(from), b = stageOf(to);
  if (!a || !b || calm.matches || document.hidden) return Promise.resolve();
  const [ax, ay] = center(a), [bx, by] = center(b);
  const packet = h("i", { class: `packet${quiet ? " quiet" : ""}` });
  $("#map").append(packet);
  return packet.animate(
    [{ transform: `translate(${ax}px, ${ay}px)` }, { transform: `translate(${bx}px, ${by}px)` }],
    { duration: ms, easing: "ease-in-out" }).finished.catch(() => {}).then(() => packet.remove());
}

// Background traffic, shown while no request is being replayed.
function animateTraffic() {
  const lead = leader();
  for (const node of nodes.values()) {
    const commit = node.state?.raft.commit_index ?? 0;
    const moved = node.lastCommit && commit > node.lastCommit;
    node.lastCommit = commit;
    const work = node.work ?? [];
    node.work = [];
    if (story.playing) continue;
    if (moved && node === lead) {
      send("client", [node.id, "node"], { quiet: true });
      send([node.id, "log"], [node.id, "commit"], { quiet: true });
      send([node.id, "commit"], [node.id, "memory"], { quiet: true });
    } else if (moved && lead) {
      send([lead.id, "log"], [node.id, "log"], { quiet: true });
    }
    if (work.some(ev => ev.type === "flush")) send([node.id, "memory"], [node.id, "l0"], { ms: 900 });
    if (work.some(ev => ev.type === "compaction" && ev.detail.from_level === 0)) send([node.id, "l0"], [node.id, "deep"], { ms: 900 });
  }
}

// ---- telling the story of a request ----

const STEP_MS = 1500;
const story = { steps: [], at: -1, playing: false, run: 0 };

function say(...content) {
  story.run++;
  story.playing = false;
  story.steps = [];
  light();
  $("#story").replaceChildren(...flatten(content));
}

function tell(title, steps) {
  say(
    h("div", { class: "head" }, h("p", { class: "answer" }, title),
      h("div", { class: "buttons" },
        h("button", { onclick: () => step(story.at - 1) }, "Back"),
        h("button", { onclick: () => step(story.at + 1) }, "Next"),
        h("button", { onclick: () => play() }, "Replay"))),
    h("p", { class: "hint" }, "In slow motion. The times are the real ones, counted from when the request arrived."),
    h("ol", {}, steps.map((s, i) => h("li", {}, h("button", { onclick: () => step(i) },
      h("span", {}, s.text), h("span", { class: "at" }, s.us == null ? "" : micros(s.us)))))));
  story.steps = steps;
  play();
}

async function play() {
  const run = ++story.run;
  story.playing = true;
  for (let i = 0; i < story.steps.length; i++) {
    const wait = new Promise(r => setTimeout(r, STEP_MS));
    await show(i);
    await wait;
    if (run !== story.run) return;
  }
  story.playing = false;
}

function step(i) {
  if (i < 0 || i >= story.steps.length) return;
  story.run++;
  story.playing = false;
  show(i);
}

async function show(i) {
  story.at = i;
  $("#story").querySelectorAll("li").forEach((li, n) => { li.className = n === i ? "now" : n < i ? "done" : ""; });
  light(i - 1);
  const run = story.run;
  for (const hop of story.steps[i].hops ?? []) {
    await Promise.all(hop.map(([from, to]) => send(from, to)));
    if (run !== story.run) return;
    light(i, hop.map(([, to]) => to));
  }
}

// Marks every place the request has been to by step `upTo`, and where it is now.
function light(upTo = -1, now = []) {
  document.querySelectorAll("#map .lit, #map .now").forEach(el => el.classList.remove("lit", "now"));
  for (const s of story.steps.slice(0, upTo + 1)) {
    for (const [, to] of (s.hops ?? []).flat()) stageOf(to)?.classList.add("lit");
  }
  for (const place of now) stageOf(place)?.classList.add("now");
}

// Followers finish a little later than the leader answers.
async function followerSteps(node, trace) {
  let steps = [];
  for (let i = 0; i < 6; i++) {
    try {
      steps = (await getJSON(`${node.url}/api/trace?index=${trace.index}&term=${trace.term}`)).steps;
    } catch { return []; }
    if (steps.some(s => s.name === "applied")) break;
    await new Promise(r => setTimeout(r, 40));
  }
  return steps;
}

async function writeStory(r, request) {
  const { trace, node: L } = r;
  const others = [...nodes.values()].filter(n => n.id !== L);
  const copies = await Promise.all(others.map(async n => [n, await followerSteps(n, trace)]));
  const start = trace.steps[0].at;
  const when = (steps, name, peer) => {
    const s = steps.find(x => x.name === name && (peer == null || x.peer === peer));
    return s && s.at - start;
  };
  const own = name => when(trace.steps, name);
  const committed = own("commit"), applied = own("applied");

  const later = [], steps = [
    { us: own("batched"), hops: [[["client", [L, "node"]]]], text: `${request} goes to node ${L}, because it is the leader.` },
    { us: own("appended"), hops: [[[[L, "node"], [L, "log"]]]],
      text: `The leader writes it to its Raft log as entry #${num(trace.index)}${trace.batch > 1 ? `, together with ${plural(trace.batch - 1, "other write")} that came in at the same time` : ""}, and syncs the disk.` },
  ];
  let confirmed = 1;
  for (const [n, copy] of copies) {
    const acked = when(trace.steps, "acked", n.id) ?? when(copy, "appended");
    if (acked == null) {
      later.push({ text: `Node ${n.id} is ${n.state ? "cut off" : "down"} and doesn't get it. The leader will send it once the node is back.` });
      continue;
    }
    if (acked <= committed) confirmed++;
    steps.push({ us: acked, hops: [[[[L, "log"], [n.id, "log"]]]], text: `Node ${n.id}, a follower, copies it to its own log, syncs the disk and confirms.` });
    const done = when(copy, "applied");
    if (done != null) {
      later.push({ us: done, hops: [[[[n.id, "log"], [n.id, "commit"]]], [[[n.id, "commit"], [n.id, "memory"]]]],
        text: `Node ${n.id} hears from the leader that the entry is committed, and applies it too.` });
    }
  }
  steps.push(
    { us: committed, hops: [[[[L, "log"], [L, "commit"]]]], text: `${confirmed} of ${nodes.size} nodes have it on disk. That is a majority, so it is committed and can't be lost.` },
    { us: applied, hops: [[[[L, "commit"], [L, "memory"]]]], text: "The leader applies it to its storage engine, where it lands in the memtable." },
    { us: applied, hops: [[[[L, "memory"], "client"]]], text: "The client gets its answer." });
  steps.sort((a, b) => a.us - b.us);
  return [micros(applied), [...steps, ...later.sort((a, b) => (a.us ?? Infinity) - (b.us ?? Infinity))]];
}

function readStory(r, request) {
  const { trace, node: L, path } = r;
  const us = name => trace.steps.find(s => s.name === name).at - trace.steps[0].at;
  const others = live().filter(n => n.id !== L && !n.state.fault.isolated);
  const steps = [
    { us: 0, hops: [[["client", [L, "node"]]]], text: `${request} goes to node ${L}, because it is the leader.` },
    { us: us("leadership_confirmed"), hops: [others.map(n => [[L, "node"], [n.id, "node"]]), others.map(n => [[n.id, "node"], [L, "node"]])],
      text: "It checks with the others that it still is the leader. Otherwise it could answer with old data." },
  ];

  let last = "node";
  const places = [["memory", s => s.where === "memtable" || s.where === "immutable"], ["l0", s => s.where === "L0"], ["deep", s => /^L[1-9]/.test(s.where)]];
  for (const [stage, belongs] of places) {
    const looked = path.steps.filter(belongs);
    if (!looked.length) continue;
    const count = (...results) => looked.filter(s => results.includes(s.result)).length;
    const hit = looked.find(s => s.result === "hit"), gone = looked.find(s => s.result === "tombstone");
    const where = s => s.file ? `file ${s.file}${stage === "deep" ? ` of ${s.where}` : ""}` : "the memtable";
    const skipped = [];
    if (count("out_of_range", "no_file_covers_key")) skipped.push(`${plural(count("out_of_range", "no_file_covers_key"), stage === "deep" ? "level or file" : "file", stage === "deep" ? "levels or files" : "files")} can't have it, judging by the key range`);
    if (count("bloom_skip")) skipped.push(`the bloom filter rules out ${plural(count("bloom_skip"), "file")}`);
    if (count("bloom_false_positive")) skipped.push(`${plural(count("bloom_false_positive"), "file")} was searched in vain`);
    const outcome = hit ? `The newest version is in ${where(hit)}.` : gone ? `There is a delete marker in ${where(gone)}, so the key is gone.` : "Not here.";
    const intro = { memory: "It looks in the memtable first.", l0: "Then in the L0 files, newest first.", deep: "Then in L1 and below." }[stage];
    const reason = skipped.join(", ");
    steps.push({ hops: [[[[L, last], [L, stage]]]],
      text: `${intro} ${reason ? `${reason[0].toUpperCase()}${reason.slice(1)}. ` : ""}${outcome}` });
    last = stage;
  }
  steps.push({ us: us("engine_read"), hops: [[[[L, last], "client"]]], text: r.found ? "The client gets the value." : "The client hears that the key doesn't exist." });
  return [micros(us("engine_read")), steps];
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
  grid.style.gridTemplateColumns = `120px repeat(${LOG_COLUMNS}, minmax(22px, 1fr)) 200px`;

  const cells = [h("span")];
  for (let i = first; i < first + LOG_COLUMNS; i++) {
    cells.push(h("span", { class: "idx" }, ((i === first && i % 5 !== 4) || i % 5 === 0) && i <= last ? num(i) : ""));
  }
  cells.push(h("span"));

  for (const node of nodes.values()) {
    cells.push(h("span", { class: "who" }, `Node ${node.id} `, h("small", {}, describeNode(node)[0].toLowerCase())));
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

async function onLeader(path, body, timeout = 8000) {
  let url = (leader() ?? live()[0])?.url;
  if (!url) throw new Error("no node is up");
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

$("#op").addEventListener("submit", async e => {
  e.preventDefault();
  const op = e.submitter?.value ?? "put";
  const { key, value } = Object.fromEntries(new FormData(e.target));
  try {
    const r = await onLeader("/api/op", { op, key, value });
    if (op === "get") {
      const [took, steps] = readStory(r, `Get ${key}`);
      tell(r.found ? `${key} = ${r.value}, read in ${took}` : `${key} doesn't exist, checked in ${took}`, steps);
    } else {
      const [took, steps] = await writeStory(r, op === "put" ? `Put ${key} = ${value}` : `Delete ${key}`);
      tell(`${op === "put" ? "Stored" : "Deleted"} ${key} in ${took}`, steps);
    }
  } catch (err) {
    say(h("p", { class: "bad" }, `Refused: ${err.message}`));
  }
  refresh();
});

$("#load").addEventListener("submit", async e => {
  e.preventDefault();
  const f = e.target.elements;
  f.go.disabled = true;
  say(h("p", { class: "answer" }, `Writing ${num(f.n.value)} keys`),
    h("p", { class: "hint" }, "Small dots are entries on their way through the cluster. Large ones are a memtable being flushed to L0, or L0 being merged into L1."));
  try {
    const r = await onLeader("/api/load",
      { n: Number(f.n.value), value_size: Number(f.size.value), key_space: Number(f.keys.value) }, 180000);
    say(h("p", { class: "answer" }, `${num(r.written)} writes in ${(r.duration_ms / 1000).toFixed(1)} s, ${num(r.ops_per_sec)} per second`),
      r.failed > 0 && h("p", { class: "warn" }, `${num(r.failed)} failed: ${r.error}`));
  } catch (err) {
    say(h("p", { class: "bad" }, `Load stopped: ${err.message}`));
  }
  f.go.disabled = false;
});

// ---- timeline ----

const sentences = {
  boot: () => ["Came up", ""],
  unreachable: () => ["Went down", ""],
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
      h("span", {}, `Node ${e.node}`),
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

$("[aria-label='Filter events']").addEventListener("click", e => {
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
  renderMap();
  animateTraffic();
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
