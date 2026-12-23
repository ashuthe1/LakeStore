import { $, h, num } from "./util.js";
import { nodes, view, leader, live, discover, pollAll, onLeader } from "./cluster.js";
import { buildPicture, renderPicture, animateTraffic, setFault, setAnswer } from "./picture.js";
import { currentScene, isPinned, goLive, say, idle, setIdle, setChapter, begin, isLatest } from "./player.js";
import { runWrite, runRead, runFlush, runCompact, runTour, runFailover } from "./stories.js";
import { renderEvents } from "./timeline.js";
import { renderInside, openFile } from "./inside.js";

const POLL_MS = 700;

function renderHealth() {
  const el = $("#health");
  const lead = leader();
  const ids = list => list.length > 1 ? `Nodes ${list.slice(0, -1).join(", ")} and ${list.at(-1)} are` : `Node ${list[0]} is`;
  const down = [...nodes.values()].filter(n => !n.state).map(n => n.id);
  const cut = live().filter(n => n.state.fault.isolated).map(n => n.id);
  const failing = live().find(n => n.state.engine.error);

  const text = [`${nodes.size - down.length} of ${nodes.size} nodes up.`];
  let cls = "good";
  if ((nodes.size - down.length - cut.length) * 2 <= nodes.size) {
    text.push("No majority, so there is no leader and requests are refused.");
    cls = "bad";
  } else if (lead) {
    text.push(`Node ${lead.id} is the leader.`);
    if (down.length || cut.length) cls = "warn";
  } else {
    text.push("Electing a leader.");
    cls = "warn";
  }
  if (down.length) text.push(`${ids(down)} down.`);
  if (cut.length) text.push(`${ids(cut)} cut off.`);
  if (failing) {
    text.push(`Storage error on node ${failing.id}: ${failing.state.engine.error}`);
    cls = "bad";
  }
  el.className = cls;
  el.textContent = text.join(" ");
}

function render() {
  renderHealth();
  renderPicture(currentScene());
  animateTraffic(isPinned() || view.paused);
  renderEvents();
  renderInside();
}

const refresh = () => pollAll().then(render);

const suggestion = (title, text, action) => h("button", { class: "suggestion", onclick: action }, h("b", {}, title), h("small", {}, text));

setIdle(() => [
  h("h2", {}, "Follow your data"),
  h("p", { class: "hint" }, "Set or get a key on the left and watch where it goes, one step at a time."),
  h("div", { class: "suggestions" },
    suggestion("Play the tour", "The life of one key, from the first write to the last merge. Takes about three minutes.", runTour),
    suggestion("Cut off the leader", "The other nodes notice, and elect a new one.", runFailover),
    suggestion("Write 20,000 keys", "Memtables fill up, get written to disk and are merged.", () => $("#load").requestSubmit())),
]);

$("#tour").addEventListener("click", runTour);

$("#op").addEventListener("submit", e => {
  e.preventDefault();
  const op = e.submitter?.value ?? "put";
  const { key, value } = Object.fromEntries(new FormData(e.target));
  if (!key) return;
  setChapter("");
  if (op === "get") runRead(key);
  else runWrite(op, key, value);
});
$("#op").key.addEventListener("input", e => { view.key = e.target.value; refresh(); });

$("#load").addEventListener("submit", async e => {
  e.preventDefault();
  const f = e.target.elements;
  f.go.disabled = true;
  const run = begin();
  setChapter("");
  view.followLeader = true;
  $("#loadmenu").open = false;
  setAnswer("");
  say(h("h2", {}, `Writing ${num(f.n.value)} keys`),
    h("p", { class: "hint" }, "Dots are entries on their way. Labels show a memtable being written to L0, or files being merged into the next level."));
  try {
    const r = await onLeader("/api/load",
      { n: Number(f.n.value), value_size: Number(f.size.value), key_space: Number(f.keys.value) }, 180000);
    if (isLatest(run)) say(h("h2", {}, `${num(r.written)} keys written`),
      h("p", {}, `${(r.duration_ms / 1000).toFixed(1)} seconds, ${num(r.ops_per_sec)} writes per second.`),
      r.failed > 0 && h("p", { class: "warn" }, `${num(r.failed)} failed: ${r.error}.`),
      h("div", { class: "after" }, h("button", { class: "primary", onclick: () => runRead($("#op").key.value || "city") }, `Get ${$("#op").key.value || "city"}`)));
  } catch (err) {
    if (isLatest(run)) say(h("h2", {}, "Load stopped"), h("p", { class: "bad" }, `${err.message}.`));
  }
  f.go.disabled = false;
});

$("#tabs").addEventListener("click", e => {
  const b = e.target.closest("[data-tab]");
  if (!b) return;
  view.tab = b.dataset.tab;
  for (const x of $("#tabs").children) x.setAttribute("aria-selected", x === b);
  refresh().then(() => renderInside(true));
});

document.addEventListener("click", e => {
  for (const menu of document.querySelectorAll("details.menu[open]")) {
    if (!menu.contains(e.target) || e.target.closest("details.menu button")) menu.open = false;
  }
});

$("#pause").addEventListener("click", e => {
  view.paused = !view.paused;
  e.target.textContent = view.paused ? "Resume updates" : "Pause updates";
  e.target.setAttribute("aria-pressed", view.paused);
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

try {
  await discover();
  buildPicture({
    onSelect: id => { begin(); goLive(); idle(); Object.assign(view, { selected: id, followLeader: false }); refresh(); },
    onFault: (node, change) => setFault(node, change)
      .catch(err => say(h("h2", {}, `Couldn't change node ${node.id}`), h("p", { class: "bad" }, `${err.message}.`)))
      .then(refresh),
    onFlush: () => { setChapter(""); runFlush(); },
    onCompact: () => { setChapter(""); runCompact(); },
    onFile: openFile,
  });
  idle();
  for (;;) {
    if (!view.paused && !document.hidden) await refresh();
    await new Promise(r => setTimeout(r, POLL_MS));
  }
} catch (e) {
  $("#health").className = "bad";
  $("#health").textContent = `Can't reach this node: ${e.message}`;
}
