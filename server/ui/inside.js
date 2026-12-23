import { $, h, flatten, num, bytes, plural, percent, isInternal, showKey, showValue } from "./util.js";
import { view, selected, getJSON } from "./cluster.js";

const describeOp = o => isInternal(o.key) ? `applied index = ${showValue(o)}` : o.op === "PUT"
  ? `PUT ${o.key} = ${o.value ?? ""}${o.value_truncated ? `… (${bytes(o.value_len)})` : ""}` : `${o.op} ${o.key}`;

function describeEntry(e) {
  if (e.noop) return "no-op a new leader starts its term with";
  const more = e.op_count - (e.ops?.length ?? 0);
  return (e.ops ?? []).map(describeOp).join("\n") + (more > 0 ? `\nand ${num(more)} more` : "");
}

function numbersView(node) {
  const e = node.state.engine, s = e.stats, cache = e.block_cache;
  const stat = (name, value, note) => h("div", {}, h("dt", {}, name), h("dd", {}, value), note && h("small", {}, note));
  return h("dl", { class: "stats" },
    stat("Background work", e.background),
    stat("Memtables written to disk", num(s.memtable_flushes)),
    stat("Merges", num(s.major_compactions), `${bytes(s.compacted_bytes)} read`),
    stat("Write amplification", s.user_bytes ? `${(s.table_bytes_written / s.user_bytes).toFixed(1)}×` : "–",
      `${bytes(s.table_bytes_written)} of files for ${bytes(s.user_bytes)} of writes`),
    stat("Times writes had to wait", num(s.write_stalls)),
    stat("Skipped by bloom filters", percent(s.bloom_skips, s.bloom_checks), `of ${plural(s.bloom_checks, "file lookup")}`),
    stat("Found in block cache", percent(cache.hits, cache.hits + cache.misses), `${bytes(cache.used_bytes)} of ${bytes(cache.capacity_bytes)} used`));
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

const views = { numbers: numbersView, raft: raftView, memtable: memtableView, files: filesView };

export function renderInside(force = false) {
  const node = selected();
  $("#inside").textContent = `node ${view.selected}`;
  const host = $("#detail");
  if (!node?.state) {
    host.replaceChildren(h("p", { class: "hint" }, "This node isn't answering. Pick another one in the picture."));
    return;
  }
  // Don't yank a table away from someone reading it.
  if (!force && ($(".tall", host)?.scrollTop ?? 0) > 0) return;
  host.replaceChildren(views[view.tab](node));
}

export async function openFile(node, dir, name) {
  $("h2", dialog).textContent = `${dir}/${name} on node ${node.id}`;
  const body = $(".body", dialog);
  body.replaceChildren(h("p", { class: "hint" }, "Decoding…"));
  if (!dialog.open) dialog.showModal();
  try {
    const { kind, data } = await getJSON(`${node.url}/api/file?dir=${dir}&name=${encodeURIComponent(name)}`,
      { signal: AbortSignal.timeout(20000) });
    body.replaceChildren(...flatten(fileViews[kind](data)));
  } catch (e) {
    body.replaceChildren(h("p", { class: "bad" }, `Couldn't decode it: ${e.message}. A merge may have just deleted it.`));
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

