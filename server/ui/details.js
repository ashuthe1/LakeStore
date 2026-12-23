// Close-ups of what a step works on, with the real data.
import { h, num, bytes, plural, isInternal } from "./util.js";
import { rangeText } from "./picture.js";

export const check = (ok, name, text, ...more) =>
  h("li", { class: ok ? "yes" : "no" }, h("b", {}, name), h("span", {}, text), ...more);
export const checks = (...items) => h("ul", { class: "checks" }, ...items);
export const facts = (...rows) => h("dl", { class: "facts" }, rows.filter(Boolean).map(([k, v]) => [h("dt", {}, k), h("dd", {}, v)]));

const short = (text, n = 18) => text.length > n ? `${text.slice(0, n)}…` : text;
const name = key => isInternal(key) ? "(internal)" : short(key);

// The express lanes of the skip list, from the sparsest to the full list.
export function skipList(list, key, entries) {
  return h("div", { class: "closeup" },
    h("p", {}, `The memtable is a skip list. The upper levels skip most entries, so ${plural(list.comparisons, "comparison")} ${list.comparisons === 1 ? "was" : "were"} enough among ${plural(entries, "entry", "entries")}.`),
    h("ol", { class: "lanes" }, list.levels.map(l => h("li", {},
      h("small", {}, `Level ${l.level}`),
      h("span", {}, l.moves === 0 ? "" : l.moves > 1 ? `${plural(l.moves, "step")} to ` : "to ",
        l.moves > 0 && h("span", { class: "node" }, name(l.passed.at(-1))),
        l.stopped_at === key ? [" then ", h("span", { class: "node own" }, name(key))]
          : h("span", { class: "stop" }, `${l.moves ? ", " : ""}${l.stopped_at ? `next is ${name(l.stopped_at)}, too far` : "next is the end"}`))))));
}

function bloom(s) {
  const miss = s.bloom.findIndex(b => !b.set);
  return h("ol", { class: "bits" }, s.bloom.map((b, i) => h("li", {
    class: `${b.set ? "set" : "clear"}${miss >= 0 && i > miss ? " unused" : ""}`,
    "data-tip": `Bit ${num(b.bit)} of ${num(s.bloom_bits)} is ${b.set ? "set" : "not set"}`,
  }, b.set ? "1" : "0")));
}

function index(s) {
  return h("ol", { class: "mini" }, s.index.map(i => h("li", { class: i.block === s.block ? "own" : null },
    h("span", {}, `Block ${num(i.block)}`), h("span", {}, `up to ${name(i.last_key)}`))));
}

function block(s, key) {
  return h("ol", { class: "mini" }, s.entries.filter(e => !isInternal(e.key)).map(e => h("li", { class: e.key === key ? "own" : null },
    h("span", {}, name(e.key)), h("span", {}, e.type === "DEL" ? "deleted" : short(e.value)))));
}

// Everything one table is asked before its data is read.
export function insideFile(s, key) {
  const range = check(true, "Key range", `${rangeText(s)}, so it could be here`);
  if (s.result === "bloom_skip") {
    return checks(range, check(false, "Bloom filter", "One of the bits for this key isn't set, so the key was never added to the file.", bloom(s)));
  }
  return checks(range,
    check(true, "Bloom filter", `All ${s.bloom.length} bits for this key are set, so it is probably here.`, bloom(s)),
    check(true, "Index", `The first block that ends at or after the key is number ${num(s.block)} of ${num(s.block_count)}.`, index(s)),
    check(true, "Data block", `${bytes(s.block_size)} with ${plural(s.block_entries, "entry", "entries")}, ${s.cached ? "already in the block cache" : "read from disk"}.`, block(s, key)),
    s.result === "bloom_false_positive" ? check(false, "Not found", "The bits were set by other keys. This happens for about 1 in 100 lookups.")
      : check(true, "Found", `Sequence ${num(s.seq)}, the newest version in this file.`));
}

// One record in the write-ahead log: the write and the applied index together.
export function logRecord(record, index) {
  return h("div", { class: "closeup" },
    h("p", {}, "One record, protected by a checksum. It also says how far the Raft log is applied, so the data and that number can't be separated by a crash."),
    h("ol", { class: "mini" },
      h("li", { class: "own" }, h("span", {}, record.type === "DEL" ? `delete ${short(record.key)}` : `${short(record.key)} = ${short(record.value)}`), h("span", {}, `sequence ${num(record.seq)}`)),
      record.count > 2 && h("li", {}, h("span", {}, plural(record.count - 2, "other write")), h("span", {})),
      h("li", {}, h("span", {}, `applied index = ${num(index)}`), h("span", {}, `sequence ${num(record.seq + record.count - 1)}`))));
}
