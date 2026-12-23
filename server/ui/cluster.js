// Polls every node and keeps what they said.
import { h } from "./util.js";

const HISTORY = 90;
const LOG_ENTRIES = 64;

export const nodes = new Map(); // id -> {id, url, state, samples, events, engineEvents}
export const view = { selected: null, followLeader: true, key: "city", tab: "numbers", paused: false };

export const live = () => [...nodes.values()].filter(n => n.state);
export const others = id => [...nodes.values()].filter(n => n.id !== id);
export const selected = () => nodes.get(view.selected);

export function leader() {
  return live().filter(n => n.state.raft.state === "Leader")
    .sort((a, b) => b.state.raft.term - a.state.raft.term)[0];
}

export async function getJSON(url, options) {
  const res = await fetch(url, { cache: "no-store", signal: AbortSignal.timeout(2500), ...options });
  const body = await res.json();
  if (!res.ok) throw Object.assign(new Error(body.error || `HTTP ${res.status}`), { status: res.status, body });
  return body;
}

export const post = (url, body, timeout = 8000) =>
  getJSON(url, { method: "POST", body: JSON.stringify(body), signal: AbortSignal.timeout(timeout) });

export async function onLeader(path, body, timeout) {
  let url = (leader() ?? live()[0])?.url;
  if (!url) throw new Error("no node is up");
  for (let attempt = 0; ; attempt++) {
    try {
      return await post(url + path, body, timeout);
    } catch (e) {
      if (e.status !== 409 || attempt === 3) throw e;
      if (e.body.leader_debug) url = `http://${e.body.leader_debug}`;
      else await new Promise(r => setTimeout(r, 300));
    }
  }
}

export async function discover() {
  const self = await getJSON("/api/state?entries=0&log=0");
  const peers = Object.entries(self.debug_peers_hint ?? {});
  for (const [id] of peers.length ? peers : [[self.node_id]]) {
    const own = Number(id) === self.node_id;
    nodes.set(Number(id), {
      id: Number(id), url: own ? location.origin : `http://${self.debug_peers_hint[id]}`,
      state: null, error: null, samples: [], events: [], engineEvents: [], lastEvent: 0, started: 0,
    });
  }
  view.selected = self.node_id;
}

async function poll(node) {
  const shown = node.id === view.selected;
  const query = new URLSearchParams({
    entries: shown && view.tab === "memtable" ? 500 : 0,
    log: shown && view.tab === "raft" ? 300 : LOG_ENTRIES,
    since: node.lastEvent,
  });
  if (shown && view.key) query.set("key", view.key);
  try {
    const st = await getJSON(`${node.url}/api/state?${query}`);
    if (st.started !== node.started) {
      const restarted = node.started && node.lastEvent;
      node.started = st.started;
      if (restarted) {
        Object.assign(node, { lastEvent: 0, samples: [], prev: null, engineSeen: 0 });
        addEvent(node, { ts: st.started, type: "boot" });
        return poll(node);
      }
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
  node.events = node.events.slice(-400);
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
      node.engineEvents.push(ev);
      node.engineSeen = ev.ts;
      node.engineId = ev.id;
    }
  }
  node.engineEvents = node.engineEvents.slice(-100);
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

let running = null;
export function pollAll() {
  running ??= Promise.all([...nodes.values()].map(poll)).finally(() => {
    running = null;
    if (view.followLeader && leader() && view.selected !== leader().id) view.selected = leader().id;
  });
  return running;
}

// A poll that is certain to have started after this call.
export async function pollFresh() {
  await running;
  await pollAll();
}

// The state as the code names it, and what it means right now.
export function describeNode(node) {
  const st = node.state;
  if (!st) return ["Down", "The process isn't answering", "bad"];
  const role = { PreCandidate: "Candidate" }[st.raft.state] ?? st.raft.state;
  if (st.fault.isolated) return [role, "Up, but cut off", "warn"];
  if (role === "Leader") return [role, "Up, takes all requests", "good"];
  if (role === "Candidate") return [role, "Up, asking for votes", "warn"];
  if (!st.raft.leader_id) return [role, "Up, waiting for a leader", "warn"];
  const p = leader()?.state.raft.peer_progress?.[node.id];
  const lag = p ? leader().state.raft.last_log_index - p.match_index : 0;
  if (p?.snapshotting) return [role, "Up, receiving a snapshot", "warn"];
  if (lag > 200) return [role, `Up, ${lag.toLocaleString("en-US")} entries behind`, "warn"];
  return [role, `Up, follows node ${st.raft.leader_id}`, "good"];
}

export const light = cls => h("i", { class: `light ${cls}` });
