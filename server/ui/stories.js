// Turns what the nodes report about a request into a story for the player.
import { h, num, bytes, micros, plural, join } from "./util.js";
import { check, checks, facts, insideFile, skipList, logRecord } from "./details.js";
import { nodes, view, others, leader, getJSON, onLeader, post, pollFresh } from "./cluster.js";
import { versionsOf, setFault } from "./picture.js";
import { tell, say, setChapter, begin, isLatest } from "./player.js";

const refused = err => say(h("h2", {}, "Refused"), h("p", { class: "bad" }, `${err.message[0].toUpperCase()}${err.message.slice(1)}.`));
const nanos = ns => ns < 1000 ? "less than a microsecond" : micros(ns / 1000);
const short = (text, n = 24) => text.length > n ? `${text.slice(0, n)}…` : text;

async function storageOf(id, key) {
  Object.assign(view, { key, selected: id, followLeader: false });
  await pollFresh();
  const s = nodes.get(id).state?.storage;
  if (!s) throw new Error(`node ${id} isn't answering`);
  return s;
}

// Followers finish a little later than the leader answers.
async function followerTrace(node, trace) {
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

// ---- Set and delete ----

export async function runWrite(op, key, value, { brief = false } = {}) {
  const label = op === "put" ? `${short(key)} = ${short(value)}` : `delete ${short(key)}`;
  const run = begin();
  let L, before, r, copies, after;
  try {
    if (!leader()) throw new Error("there is no leader, because no majority of nodes can talk to each other");
    before = await storageOf(leader().id, key);
    r = await onLeader("/api/op", { op, key, value });
    L = r.node;
    copies = await Promise.all(others(L).map(async n => ({ n, steps: await followerTrace(n, r.trace) })));
    after = await storageOf(L, key);
  } catch (err) {
    if (isLatest(run)) refused(err);
    return false;
  }
  if (!isLatest(run)) return false;

  const { trace } = r, start = trace.steps[0].at;
  const at = (steps, name, peer) => {
    const s = steps.find(x => x.name === name && (peer == null || x.peer === peer));
    return s && s.at - start;
  };
  const committed = at(trace.steps, "commit"), applied = at(trace.steps, "applied");
  const got = copies.map(c => ({ id: c.n.id, us: at(trace.steps, "acked", c.n.id) ?? at(c.steps, "appended"), done: at(c.steps, "applied") }))
    .filter(c => c.us != null).sort((a, b) => a.us - b.us);
  const missed = copies.filter(c => !got.some(g => g.id === c.n.id)).map(c => c.n);
  const everyone = [L, ...got.map(g => g.id)];
  const confirmed = 1 + got.filter(g => g.us <= committed).length;
  const entry = { term: trace.term, op_count: trace.batch, ops: [{ op: op === "put" ? "PUT" : "DEL", key, value }] };
  const raft = more => ({ raft: { index: trace.index, entry, ...more } });

  const [mine, previous] = versionsOf(after);
  const rows = after.memtable.rows, i = rows.findIndex(x => x.key === key);
  const left = rows.slice(0, Math.max(0, i)).at(-1)?.key, right = rows.slice(i).find(x => x.key !== key)?.key;
  const spot = left && right ? `between ${short(left)} and ${short(right)}` : left ? `after ${short(left)}` : right ? `before ${short(right)}` : "it is the only key in there";

  const previousTerm = nodes.get(L).state?.raft_log_decoded.find(e => e.index === trace.index - 1)?.term;
  const nodeList = [{ id: L, us: at(trace.steps, "appended") }, ...got].sort((a, b) => a.us - b.us);
  const record = after.wal.records.findLast(x => x.key === key && x.seq === mine?.seq);
  const absent = missed.length ? ` ${missed.map(n => `Node ${n.id} is ${n.state ? "cut off" : "down"} and gets it once it is back.`).join(" ")}` : "";
  const agree = [
    { title: "To the leader", us: at(trace.steps, "batched"), hops: [[["client", `node:${L}`, label]]], now: [`node:${L}`], scene: raft({ seen: [] }),
      code: ["op", "propose"],
      text: `The client asks node ${L}. Only the leader takes writes, so that all nodes see them in the same order.` },
    { title: "Into the leader's log", us: at(trace.steps, "appended"), hops: [[[`node:${L}`, `log:${L}`, label]]], scene: raft({ seen: [L] }),
      code: ["proposer", "submit", "start", "appendLocal", "appendLog"],
      detail: facts(["Position", `#${num(trace.index)}`], ["Term", `${num(trace.term)}, the number of this leader's election`], ["Writes in it", num(trace.batch)]),
      text: `Node ${L} adds it to its Raft log as entry #${num(trace.index)}${trace.batch > 1 ? `, together with ${plural(trace.batch - 1, "other write")},` : ""} and waits until the disk has it. It doesn't count yet.` },
    got.length && { title: "Copied to the followers", us: got[0].us, scene: raft({ seen: everyone }),
      hops: [got.map(g => [`log:${L}`, `log:${g.id}`, label]), got.map(g => [`log:${g.id}`, `node:${L}`, "stored"])],
      code: ["sendEntries", "handleAppend", "appendLog"],
      detail: h("div", { class: "closeup" },
        facts(["Message", "AppendEntries"], ["Term", num(trace.term)], ["Entry before", `#${num(trace.index - 1)}${previousTerm ? `, term ${num(previousTerm)}` : ""}`], ["New entry", `#${num(trace.index)}, ${label}`]),
        h("p", {}, `A follower only accepts it if its own entry #${num(trace.index - 1)} has the same term. That one check proves that everything before it is identical too.`)),
      text: `They write it to their own logs and confirm: ${join(got.map(g => `node ${g.id} after ${micros(g.us)}`))}.${absent}` },
    { title: "Committed", us: committed, scene: raft({ seen: everyone, committed: [L] }), now: [`log:${L}`],
      code: ["advanceCommit", "majority"],
      detail: checks(...nodeList.map(n => check(n.us <= committed, `Node ${n.id}`, n.us <= committed ? `on disk after ${micros(n.us)}` : `later, after ${micros(n.us)}`)),
        ...missed.map(n => check(false, `Node ${n.id}`, n.state ? "cut off" : "down"))),
      text: `${confirmed} of ${nodes.size} nodes had it at this point. That is a majority, so the write can't get lost any more, even if the leader dies right now.` },
  ].filter(Boolean);

  const steps = brief ? [
    { title: "Agreed by the cluster", code: ["start", "sendEntries", "handleAppend", "advanceCommit"], us: committed, scene: raft({ seen: everyone, committed: [L] }),
      hops: [[["client", `node:${L}`, label]], [[`node:${L}`, `log:${L}`, label]], got.map(g => [`log:${L}`, `log:${g.id}`, label])],
      text: `As before, the leader and the followers store it in their logs, and it is committed once a majority has it.` },
  ] : agree;
  steps[0].scene.storage = before;
  steps.push(
    { title: "Into the write-ahead log", code: ["applier", "applyLoop", "fsmApply", "dbWrite", "walAppend"], detail: record && logRecord(record, trace.index), hops: [[[`log:${L}`, "wal", label]]], now: ["wal"], scene: { storage: { ...before, wal: after.wal } },
      text: `Now the storage engine of node ${L} gets it. It is first appended to ${after.wal.file}.log with sequence number ${num(mine?.seq)}, so that the memtable can be rebuilt after a crash.${record ? ` That took ${nanos(record.log_ns)}.` : ""}` },
    { title: "Into the memtable", code: ["dbWrite", "memAdd", "skipInsert"], detail: skipList(after.memtable.skiplist, key, after.memtable.entries), us: applied, hops: [[["wal", "mem", label]]], now: ["mem"],
      scene: { storage: after, ...raft({ seen: everyone, committed: [L], applied: [L] }) },
      text: `Then it goes into the memtable, sorted by key: ${spot}.${record ? ` That took ${nanos(record.insert_ns)}.` : ""} ${previous
        ? `The older version (${previous.type === "DEL" ? "a delete marker" : short(previous.value)}, sequence ${num(previous.seq)}) stays in ${previous.where}. Nothing is overwritten; the higher sequence number wins.`
        : op === "put" ? "No file has been touched so far, which is what makes writes fast." : "A delete is a write too: it stores a marker that hides older versions."}` },
    { title: "Answered", code: ["notify"], us: applied, hops: [[["mem", "client", "done"]]], now: ["client"], scene: { answer: op === "put" ? `${short(key)} stored` : `${short(key)} deleted` },
      text: `The client hears back after ${micros(applied)}.` });
  if (got.length && !brief) {
    steps.push({ title: "The followers catch up", code: ["followerCommit", "applier", "fsmApply"], us: Math.max(...got.map(g => g.done ?? 0)) || null, now: got.map(g => `log:${g.id}`),
      hops: [got.map(g => [`node:${L}`, `log:${g.id}`, "committed"])], scene: raft({ seen: everyone, committed: everyone, applied: everyone }),
      text: "With its next message the leader tells them that the entry is committed. They put it into their own storage engines in the same way." });
  }

  return tell({
    title: op === "put" ? `${short(key)} is stored` : `${short(key)} is deleted`,
    steps,
    next: [[`Get ${short(key)}`, () => runRead(key)], ["Write memtable to disk", () => runFlush()]],
  });
}

// ---- Get ----

export async function runRead(key, { brief = false } = {}) {
  const run = begin();
  let L, storage, r;
  try {
    if (!leader()) throw new Error("there is no leader, because no majority of nodes can talk to each other");
    storage = await storageOf(leader().id, key);
    r = await onLeader("/api/op", { op: "get", key });
    L = r.node;
    if (L !== view.selected) storage = await storageOf(L, key);
  } catch (err) {
    if (isLatest(run)) refused(err);
    return false;
  }
  if (!isLatest(run)) return false;
  const us = name => r.trace.steps.find(s => s.name === name).at - r.trace.steps[0].at;
  const reachable = others(L).filter(n => n.state && !n.state.fault.isolated);
  const ask = `${short(key)}?`, path = r.path.steps;

  const steps = [
    { title: "To the leader", code: ["op"], hops: [[["client", `node:${L}`, ask]]], now: [`node:${L}`], scene: { storage },
      text: `The client asks node ${L}, the leader.` },
    { title: "Still the leader?", code: ["readBarrier", "readIndex", "completeReads"], us: us("leadership_confirmed"), now: [`node:${L}`],
      hops: [reachable.map(n => [`node:${L}`, `node:${n.id}`, "still leader?"]), reachable.map(n => [`node:${n.id}`, `node:${L}`, "yes"])],
      text: "It checks with the others first. If it had been replaced without noticing, it would answer with old data." },
  ];
  if (brief) steps.shift();

  let from = `node:${L}`;
  const memory = path.filter(s => s.where === "memtable" || s.where === "immutable");
  const hit = memory.find(s => s.result !== "miss");
  const place = hit?.where === "immutable" ? "frozen" : "mem";
  const looked = hit ?? memory[0];
  steps.push({ title: "The memtable first", code: ["fsmGet", "dbGet", "memGet", "skipSeek"], detail: looked.entries > 0 && skipList(looked.skiplist, key, looked.entries), hops: [[[from, place, ask]]], scene: { storage },
    marks: hit ? { [place]: { cls: "hit", note: hit.result === "hit" ? "found" : "deleted" } } : { mem: { cls: "miss", note: "not here" } },
    text: hit ? `The newest version of a key is always found first, because memory is searched before the files. ${hit.result === "hit" ? `Here it is, with sequence number ${num(hit.seq)}. Older versions in files don't matter.` : "Here it is a delete marker, so the key is gone, whatever the files say."}`
      : "It has the newest writes. The key isn't among them, so the files are next." });
  from = place;

  const files = path.filter(s => /^L\d/.test(s.where));
  const skipped = files.filter(s => s.result === "out_of_range");
  if (skipped.length) {
    steps.push({ title: `${plural(skipped.length, "L0 file")} ruled out`, code: ["dbGetL0"], hops: [[[from, "level:0", ask]]],
      marks: Object.fromEntries(skipped.map(s => [`file:${s.file}`, { cls: "miss", note: "out of range" }])),
      text: `Each file knows its smallest and largest key, and ${short(key)} lies outside. ${skipped.length === 1 ? "The file isn't" : "They aren't"} even opened.` });
    from = "level:0";
  }
  for (const s of files) {
    if (s.result === "out_of_range") continue;
    if (s.result === "no_file_covers_key") {
      const level = s.where.slice(1);
      steps.push({ title: `Nothing in ${s.where}`, code: ["dbGet", "findFile"], hops: [[[from, `level:${level}`, ask]]], marks: { [`level:${level}`]: { cls: "miss", note: "no match" } },
        text: `The files of ${s.where} are sorted and don't overlap, and none of them covers ${short(key)}.` });
      from = `level:${level}`;
      continue;
    }
    const file = `file:${s.file}`, found = s.result === "hit" || s.result === "tombstone";
    steps.push({
      title: `${s.file}.ldb in ${s.where}`, detail: insideFile(s, key),
      code: s.result === "bloom_skip" ? ["dbGet", "tableGet", "bloom"] : ["dbGet", "tableGet", "bloom", "blockSeek", "getBlock"],
      main: s.result === "bloom_skip" ? "bloom" : "tableGet",
      hops: s.result === "bloom_skip" ? [[[from, file, ask]]] : s.cached ? [[[from, file, ask]], [["cache", file, `block ${s.block}`]]]
        : [[[from, file, ask]], [[file, "cache", `block ${s.block}`]]],
      marks: { [file]: found ? { cls: "hit", note: s.result === "hit" ? "found" : "deleted" } : { cls: "miss", note: s.result === "bloom_skip" ? "bloom filter: no" : "not here" } },
      text: s.result === "bloom_skip" ? "The filter rules the file out without reading any data."
        : found ? s.cached ? "One block has to be searched. It was already in the block cache, so the disk isn't touched."
          : "One block has to be read from disk. It is kept in the block cache for next time."
          : "One block was read for nothing, because the bloom filter was wrong.",
    });
    from = file;
  }
  const answer = r.found ? `${short(key)} = ${short(r.value)}` : "not found";
  steps.push({ title: "Answered", code: ["op"], us: us("engine_read"), hops: [[[from, "client", answer]]], now: ["client"], scene: { answer },
    text: r.found ? `The client gets ${short(r.value)} after ${micros(us("engine_read"))}.` : `The key doesn't exist. The client knows after ${micros(us("engine_read"))}.` });

  return tell({ title: r.found ? `${short(key)} = ${short(r.value)}` : `${short(key)} doesn't exist`, steps,
    next: [["Write memtable to disk", () => runFlush()], ["Merge a level down", () => runCompact()]] });
}

// ---- Flush and compaction ----

async function storageAction(action) {
  const id = view.selected, key = view.key;
  const before = await storageOf(id, key);
  const last = nodes.get(id).engineEvents.at(-1);
  await post(`${nodes.get(id).url}/api/storage`, { action }, 60000);
  const after = await storageOf(id, key);
  const events = nodes.get(id).engineEvents;
  return { id, key, before, after, events: events.slice(events.lastIndexOf(last) + 1) };
}

function mergeSteps(ev, before, after, key) {
  const d = ev.detail, inputs = new Set(d.inputs), outputs = new Set(d.outputs);
  const upper = before.levels[d.from_level].files.filter(f => inputs.has(f.number));
  const lower = before.levels[d.to_level].files.filter(f => inputs.has(f.number));
  const was = versionsOf(before).filter(v => inputs.has(v.file)), is = versionsOf(after).filter(v => outputs.has(v.file));
  const kept = new Set(is.map(v => v.seq));
  const detail = was.length > 0 && checks(...was.map(v =>
    check(kept.has(v.seq), v.type === "DEL" ? `${short(key)} deleted` : `${short(key)} = ${short(v.value)}`,
      `sequence ${num(v.seq)}, ${kept.has(v.seq) ? "kept" : v.type === "DEL" ? "dropped, nothing left to hide" : "dropped, outdated"}`)));
  const down = `L${d.to_level}`;
  return [
    { title: `Merging L${d.from_level} into ${down}`, code: ["majorCompaction", "pickInputs"], scene: { storage: before },
      marks: Object.fromEntries([...upper, ...lower].map(f => [`file:${f.number}`, { cls: "hit", note: "merging" }])),
      hops: [(upper.length ? upper : [null]).slice(0, 6).map(f => [f ? `file:${f.number}` : `level:${d.from_level}`, `level:${d.to_level}`, f ? bytes(f.bytes) : ""])],
      text: `${d.from_level === 0 ? "L0 files can overlap, so all of them are taken." : `One file of L${d.from_level} is taken.`} ${lower.length
        ? `${plural(lower.length, "file")} of ${down} with the same keys must be merged with ${upper.length === 1 ? "it" : "them"}.` : `No file of ${down} has the same keys, so none there needs rewriting.`} Everything is read side by side in key order.` },
    { title: "Only the newest survive", code: ["mergeInputs", "shouldDrop", "logAndApply", "removeObsolete"], main: "shouldDrop", detail, scene: { storage: after, marks: {} },
      marks: Object.fromEntries([...outputs].map(n => [`file:${n}`, { cls: "hit", note: "new" }])),
      text: `${plural(d.dropped_entries, "outdated entry was", "outdated entries were")} dropped: ${bytes(d.input_bytes)} went in, ${bytes(d.output_bytes)} came out as ${plural(d.outputs.length, "file")} without overlaps. Then the old files are deleted.` },
  ];
}

export async function runFlush() {
  const run = begin();
  let result;
  try {
    result = await storageAction("flush");
  } catch (err) {
    if (isLatest(run)) refused(err);
    return false;
  }
  if (!isLatest(run)) return false;
  const { id, key, before, after, events } = result;
  const steps = [];
  let latest = before;
  for (const ev of events) {
    const d = ev.detail;
    if (ev.type === "rotate") {
      latest = { ...before, frozen: before.memtable, wal: { file: d.new_log, bytes: 0, records: [] },
        memtable: { ...before.memtable, log: d.new_log, entries: 0, bytes: 0, rows: [], before: 0, after: 0 } };
      steps.push({ title: "The memtable is frozen", code: ["rotate"], hops: [[["mem", "frozen", plural(d.entries, "entry", "entries")]]], now: ["frozen"], scene: { storage: latest },
        text: `Normally this happens when it is full. New writes go to an empty memtable with a new log, ${d.new_log}.log, so nobody has to wait.` });
    } else if (ev.type === "flush") {
      const file = after.levels[0].files.find(f => f.number === d.file);
      latest = after;
      steps.push({ title: "Written to L0", code: ["flush", "writeL0", "tableFinish"], main: "writeL0",
        detail: facts(["Entries", num(d.entries)], ["Size", bytes(d.bytes)], ["Layout", "data blocks, bloom filter, index, footer"]), hops: [[["frozen", "level:0", bytes(d.bytes)]]], scene: { storage: after },
        marks: file ? { [`file:${d.file}`]: { cls: "hit", note: "new" } } : {},
        text: `The entries are written in key order to ${d.file}.ldb, in one go, along with an index and a bloom filter. That took ${d.ms ? `${d.ms} ms` : "less than a millisecond"}. The file never changes again.` });
      steps.push({ title: "The old log is deleted", code: ["logAndApply", "removeObsolete"], now: ["wal"],
        text: `Everything in ${before.wal.file}.log is now safe in ${d.file}.ldb.` });
    } else if (ev.type === "compaction") {
      steps.push(...mergeSteps(ev, latest === after ? before : latest, after, key));
    }
  }
  if (!steps.length) {
    say(h("h2", {}, "Nothing to write"), h("p", { class: "hint" }, `The memtable of node ${id} is empty. Set a key first.`));
    return false;
  }
  return tell({ title: "The memtable is on disk", steps,
    next: [[`Get ${short(key)}`, () => runRead(key)], ["Merge a level down", () => runCompact()]] });
}

export async function runCompact() {
  const run = begin();
  let result;
  try {
    result = await storageAction("compact");
  } catch (err) {
    if (isLatest(run)) refused(err);
    return false;
  }
  if (!isLatest(run)) return false;
  const { id, key, before, after, events } = result;
  const steps = events.filter(ev => ev.type === "compaction").flatMap(ev => mergeSteps(ev, before, after, key));
  if (!steps.length) {
    say(h("h2", {}, "Nothing to merge"), h("p", { class: "hint" }, `Node ${id} has no files yet. Write its memtable to disk first.`));
    return false;
  }
  return tell({ title: "The files are merged", steps,
    next: [[`Get ${short(key)}`, () => runRead(key)], ["Merge a level down", () => runCompact()]] });
}

// ---- Failover ----

export async function runFailover() {
  const run = begin(), old = leader();
  if (!old) return refused(new Error("there is no leader right now"));
  view.followLeader = true;
  setChapter("");
  say(h("h2", {}, `Node ${old.id} is being cut off`),
    h("p", { class: "hint" }, "The others no longer hear from their leader. After a quarter to half a second one of them asks for votes."));
  const reconnect = () => setFault(old, { isolated: false }).then(() => isLatest(run) && say(
    h("h2", {}, `Node ${old.id} is back`),
    h("p", { class: "hint" }, `It follows the new leader now. Entries it had added on its own, if any, were never confirmed to a client, so they were replaced.`)));
  try {
    const since = Date.now();
    await setFault(old, { isolated: true });
    for (let i = 0; i < 40 && isLatest(run); i++) {
      await pollFresh();
      const next = leader();
      if (next && next !== old) {
        const won = next.events.findLast(e => e.type === "leader");
        say(h("h2", {}, `Node ${next.id} took over`),
          h("p", {}, `It won the election ${num(Math.max(0, (won?.ts ?? Date.now()) - since))} ms after node ${old.id} disappeared, in term ${next.state.raft.term}. Reads and writes work again.`),
          h("p", { class: "hint" }, `Node ${old.id} still runs, but without a majority it can't confirm anything, so it stepped down. Try setting a key, then reconnect it.`),
          h("div", { class: "after" }, h("button", { class: "primary", onclick: reconnect }, `Reconnect node ${old.id}`)));
        return;
      }
      await new Promise(r => setTimeout(r, 100));
    }
  } catch (err) {
    if (isLatest(run)) refused(err);
  }
}

// ---- Tour ----

export async function runTour() {
  const run = begin();
  setChapter("");
  say(h("h2", {}, "The life of a key"), h("p", { class: "hint" }, "Adding a few other keys first, so that it has company."));
  try {
    for (const [key, value] of [["apple", "fruit"], ["dog", "animal"], ["moon", "satellite"], ["zebra", "animal"]]) {
      await onLeader("/api/op", { op: "put", key, value });
    }
  } catch (err) {
    if (isLatest(run)) refused(err);
    return;
  }
  if (!isLatest(run)) return;
  const brief = { brief: true };
  const chapters = [
    ["A write", () => runWrite("put", "city", "Paris")],
    ["Memory goes to disk", runFlush],
    ["A newer value", () => runWrite("put", "city", "Rome", brief)],
    ["Reading from memory", () => runRead("city")],
    ["To disk again", runFlush],
    ["Reading from a file", () => runRead("city", brief)],
    ["Cleaning up", runCompact],
    ["Reading after the merge", () => runRead("city", brief)],
  ];
  for (const [i, [name, play]] of chapters.entries()) {
    setChapter(`Tour, part ${i + 1} of ${chapters.length}: ${name}`);
    if (!await play()) return;
  }
  setChapter("");
}
