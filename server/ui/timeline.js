import { $, h, num, bytes, clock, plural } from "./util.js";
import { nodes } from "./cluster.js";

let filter = "all";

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

export function renderEvents() {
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

$("#filter").addEventListener("click", e => {
  const b = e.target.closest("[data-filter]");
  if (!b) return;
  filter = b.dataset.filter;
  for (const x of b.parentElement.children) x.setAttribute("aria-pressed", x === b);
  renderEvents();
});
