// The data page. Every action here is a plain HTTP request to the node, which
// passes it on through the Go client and gRPC, the same way lakectl does.
import { $, h, num, bytes, micros, plural, initTips } from "./util.js";

const PAGE = 50;
const form = $("#editor"), field = form.elements;
const drafts = new Map(); // key -> text that was typed but not stored yet
let members = [];
let loaded = null; // {key, value, exists, locked} as last read
let listed = [];
let lang = "lakectl";

async function api(method, path, params, body) {
  const res = await fetch(`${path}?${new URLSearchParams(params)}`, { method, body, cache: "no-store" });
  const data = await res.json();
  if (!res.ok && !(res.status === 404 && "found" in data)) throw new Error(data.error || `HTTP ${res.status}`);
  return data;
}

// ---- Cluster ----

async function refreshCluster() {
  const el = $("#health");
  try {
    members = await api("GET", "/api/cluster", {});
    const up = members.filter(m => m.up), lead = up.filter(m => m.state === "Leader").sort((a, b) => b.term - a.term)[0];
    el.className = !lead ? "bad" : up.length < members.length ? "warn" : "good";
    el.textContent = `${up.length} of ${members.length} nodes up. ${lead ? `Node ${lead.id} is the leader.` : "No leader, so requests have to wait."}`;
  } catch {
    el.className = "bad";
    el.textContent = "This node isn't answering.";
  }
}

// ---- Key list ----

async function list(append = false) {
  const prefix = $("#filter").elements.prefix.value;
  const params = { prefix, limit: PAGE };
  if (append && listed.length) params.after = listed.at(-1).key;
  try {
    const r = await api("GET", "/api/keys", params);
    listed = append ? [...listed, ...r.keys] : r.keys;
    $("#more").hidden = !r.more;
    $("#listed").textContent = listed.length ? `${plural(listed.length, "key")}${r.more ? ", and there are more" : ""}`
      : prefix ? "No key starts with this." : "No keys yet. Set the first one on the right.";
    $("#listed").className = "hint";
  } catch (e) {
    $("#listed").textContent = `Can't list the keys: ${e.message}`;
    $("#listed").className = "bad";
  }
  drawList();
}

function drawList() {
  $("#keys").replaceChildren(...listed.map(k => h("li", {}, h("button", {
    "aria-current": k.key === field.key.value && !k.binary ? "true" : null, disabled: k.binary,
    "data-tip": k.binary ? "This key isn't text, so it can only be used from code" : null,
    onclick: () => open(k.key),
  }, h("b", {}, k.key), drafts.has(k.key) && h("em", {}, "not stored"), h("small", {}, bytes(k.size)), h("span", {}, k.value)))));
}

// ---- Editor ----

function show(key, r) {
  loaded = { key, exists: r.found, value: r.value, locked: r.base64 || r.truncated };
  field.key.value = key;
  field.value.value = drafts.get(key) ?? r.value;
  field.value.readOnly = loaded.locked;
  drawList();
}

function open(key) {
  field.key.value = key;
  return run("get");
}

function say(cls, ...content) { $("#result").replaceChildren(h("p", { class: cls }, ...content)); }

const by = node => node ? ` by node ${node}` : "";

async function run(op) {
  const key = field.key.value;
  if (!key) { field.key.focus(); return; }
  drawCode(op);
  const waiting = setTimeout(() => say("dim", "Waiting for the cluster…"), 400);
  try {
    if (op === "put") {
      if (loaded?.key === key && loaded.locked) { say("warn", "This value is too large or not text, so it can't be edited here."); return; }
      const value = field.value.value;
      const r = await api("PUT", "/api/kv", { key }, value);
      drafts.delete(key);
      loaded = { key, exists: true, value, locked: false };
      say("good", `Stored ${key} in ${micros(r.us)}, confirmed${by(r.node)}. `, follow(key));
      log(op, key, r);
      await list();
    } else if (op === "get") {
      const stale = field.stale.checked;
      const r = await api("GET", "/api/kv", stale ? { key, stale: 1 } : { key });
      if (r.found) {
        show(key, r);
        const note = r.base64 ? " It isn't text, so it is shown in base64." : r.truncated ? ` Only the first ${bytes(256 << 10)} are shown.` : "";
        say("dim", `${bytes(r.size)}, read in ${micros(r.us)}${stale ? " from any node" : by(r.node)}.${note} `, follow(key));
      } else {
        loaded = { key, exists: false, value: "", locked: false };
        field.value.readOnly = false;
        field.value.value = drafts.get(key) ?? "";
        say("warn", `${key} doesn't exist. Type a value and press Set to create it.`);
        drawList();
      }
      log(op, key, r);
    } else {
      const old = await fetch(`/api/kv?${new URLSearchParams({ key, raw: 1 })}`, { cache: "no-store" });
      if (old.status === 404) { say("warn", `${key} doesn't exist.`); return; }
      if (!old.ok) throw new Error((await old.json()).error);
      const backup = await old.blob();
      const r = await api("DELETE", "/api/kv", { key });
      drafts.delete(key);
      loaded = null;
      field.value.value = "";
      field.value.readOnly = false;
      say("good", `Deleted ${key} in ${micros(r.us)}. `, h("button", { onclick: () => undo(key, backup) }, "Undo"));
      log(op, key, r);
      await list();
    }
  } catch (e) {
    say("bad", `That didn't work: ${e.message}.`);
  } finally {
    clearTimeout(waiting);
  }
}

async function undo(key, backup) {
  try {
    const r = await api("PUT", "/api/kv", { key }, backup);
    log("put", key, r);
    await list();
    await open(key);
  } catch (e) {
    say("bad", `Couldn't bring it back: ${e.message}`);
  }
}

let demo = false;
const follow = key => demo && h("a", { href: `/?get=${encodeURIComponent(key)}` }, "Follow this key through the system");

form.addEventListener("submit", e => {
  e.preventDefault();
  run(e.submitter?.value ?? "put");
});
form.addEventListener("keydown", e => {
  if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
    e.preventDefault();
    run("put");
  }
});
field.value.addEventListener("input", () => {
  const key = field.key.value;
  if (loaded?.key === key && loaded.value === field.value.value) drafts.delete(key);
  else if (key) drafts.set(key, field.value.value);
  drawList();
  drawCode("put");
});
field.key.addEventListener("input", () => { field.value.readOnly = false; drawList(); drawCode(); });
$("#new").addEventListener("click", () => {
  loaded = null;
  field.key.value = field.value.value = "";
  field.value.readOnly = false;
  $("#result").replaceChildren();
  drawList();
  field.key.focus();
});
$("#filter").addEventListener("submit", e => { e.preventDefault(); list(); });
let typing;
$("#filter").elements.prefix.addEventListener("input", () => { clearTimeout(typing); typing = setTimeout(list, 200); });
$("#more").addEventListener("click", () => list(true));

// ---- Session ----

function log(op, key, r) {
  const what = { put: "Set", get: r.found === false ? "Get, not found" : "Get", del: "Delete" }[op];
  const el = $("#session");
  if (el.querySelector(".hint")) el.replaceChildren();
  el.prepend(h("li", {}, h("time", {}, new Date().toLocaleTimeString("en-GB")), h("span", {}, what),
    h("button", { onclick: () => open(key) }, key), h("small", {}, micros(r.us)), h("small", {}, r.node ? `node ${r.node}` : "any node")));
  while (el.children.length > 30) el.lastChild.remove();
}

// ---- The same in code ----

const quote = s => /^[\w./:@%+=-]+$/.test(s) ? s : `'${s.replaceAll("'", `'\\''`)}'`;
const goString = s => s.includes("\n") && !s.includes("`") ? `\`${s}\`` : JSON.stringify(s);
let lastOp = "get";

function drawCode(op = lastOp) {
  lastOp = op;
  const key = field.key.value || "city", stale = field.stale.checked;
  const full = field.value.value, value = full.length > 200 ? `${full.slice(0, 200)}…` : full;
  const url = `${location.origin}/api/kv?key=${encodeURIComponent(key)}`;
  const addrs = members.map(m => m.addr);
  const text = {
    lakectl: () => {
      const cluster = `./bin/lakectl --cluster ${addrs.join(",")}`;
      return { put: `${cluster} put ${quote(key)} ${quote(value)}`, get: `${cluster} ${stale ? "get-stale" : "get"} ${quote(key)}`, del: `${cluster} del ${quote(key)}` }[op];
    },
    curl: () => ({
      put: `curl -X PUT ${quote(url)} --data-binary ${quote(value)}`,
      get: `curl ${quote(`${url}&raw=1${stale ? "&stale=1" : ""}`)}`,
      del: `curl -X DELETE ${quote(url)}`,
    })[op],
    go: () => `c := client.New([]string{${addrs.map(a => JSON.stringify(a)).join(", ")}})
defer c.Close()
${{
  put: `err := c.Put(ctx, []byte(${goString(key)}), []byte(${goString(value)}))`,
  get: `value, err := c.${stale ? "GetStale" : "Get"}(ctx, []byte(${goString(key)}))`,
  del: `err := c.Delete(ctx, []byte(${goString(key)}))`,
}[op]}`,
  }[lang]();
  $("#code").textContent = text;
}

$("#lang").addEventListener("click", e => {
  const b = e.target.closest("[data-lang]");
  if (!b) return;
  lang = b.dataset.lang;
  for (const x of b.parentElement.children) x.setAttribute("aria-pressed", x === b);
  drawCode();
});
field.stale.addEventListener("change", () => drawCode("get"));
$("#copy").addEventListener("click", async e => {
  await navigator.clipboard.writeText($("#code").textContent);
  e.target.textContent = "Copied";
  setTimeout(() => { e.target.textContent = "Copy"; }, 1500);
});

// ---- Start ----

initTips();
api("GET", "/api/info", {}).then(info => {
  demo = info.demo;
  if (demo) return;
  const how = $("#how");
  how.removeAttribute("href");
  how.dataset.tip = "Start the cluster with “make demo” to watch every request step by step";
});
await Promise.all([refreshCluster(), list()]);
if (listed.length && !listed[0].binary) await open(listed[0].key);
else drawCode("put");
setInterval(() => { if (!document.hidden) refreshCluster(); }, 3000);
addEventListener("focus", () => list());
