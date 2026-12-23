// Plays a story: a list of steps, each with a scene for the picture and parcels
// that move between its parts.
//
// step: {title, text, detail, code, us, hops, scene, now, marks}
//   hops   phases of [from, to, label], each phase moving at the same time
//   scene  what changes in the picture once the parcels have arrived
//   code   the functions that run, see codeRefs in server/source.go; main is
//          the one to open first
//   now    places the step is about
//   marks  place -> {cls, note}, kept for the rest of the story
import { $, h, flatten, micros } from "./util.js";
import { renderPicture, send, setAnswer } from "./picture.js";
import { codeView } from "./code.js";

const HOP_MS = 900;
const player = { steps: [], at: -1, pinned: false, playing: false, token: 0, chapter: "", fast: false, mode: "detail" };

// Whatever the user started last wins: a run that finds itself outdated after
// waiting for the network gives up.
let latest = 0;
export const begin = () => ++latest;
export const isLatest = run => run === latest;

export const isPinned = () => player.pinned;
export const setChapter = text => { player.chapter = text; };

export function currentScene() {
  if (!player.pinned || player.at < 0) return {};
  return sceneAt(player.at, true);
}

// Scenes build on each other, so a step only says what is new.
function sceneAt(i, arrived) {
  const scene = { marks: {} };
  player.steps.slice(0, i + 1).forEach((s, n) => {
    if (n === i && !arrived) return;
    Object.assign(scene, s.scene);
    Object.assign(scene.marks, s.marks);
  });
  const step = player.steps[i];
  for (const place of step?.now ?? []) {
    if (arrived) scene.marks[place] = { cls: "now", ...scene.marks[place] };
  }
  scene.focus = focusOf(step);
  return scene;
}

let finish = () => {};

// Which half of the picture a step plays in, so that the other can step back.
function focusOf(step) {
  const places = [...(step.hops ?? []).flat().flatMap(([from, to]) => [from, to]), ...(step.now ?? []), ...Object.keys(step.marks ?? {})];
  const raft = places.some(p => /^(node|log):/.test(p)), storage = places.some(p => !/^(node|log):|^client$/.test(p));
  return raft === storage ? "" : raft ? "raft" : "storage";
}

export function goLive() {
  player.token++;
  finish(false);
  Object.assign(player, { pinned: false, playing: false, steps: [], at: -1, chapter: "" });
  renderPicture();
}

export function say(...content) {
  const chapter = player.chapter;
  goLive();
  player.chapter = chapter;
  $("#story").replaceChildren(...flatten(content));
}

function setMode(mode, button) {
  player.mode = $("#story").dataset.mode = mode;
  for (const b of button.parentElement.children) b.setAttribute("aria-pressed", b === button);
}

const ICONS = {
  back: "M11 3 5 8l6 5z M3 3h1.5v10H3z", next: "M5 3l6 5-6 5z M11.5 3H13v10h-1.5z",
  play: "M4 2.5 13 8l-9 5.5z", pause: "M4 3h3v10H4z M9 3h3v10H9z", again: "M8 3a5 5 0 1 0 4.8 6.4l-1.5-.4A3.5 3.5 0 1 1 8 4.5V7l4-3.2L8 .8z",
};
function setIcon(button, name, label) {
  button.innerHTML = `<svg viewBox="0 0 16 16" width="14" height="14" fill="currentColor" aria-hidden="true"><path d="${ICONS[name]}"/></svg>`;
  button.setAttribute("aria-label", label);
  button.dataset.tip = label;
}
function iconButton(name, label, onclick) {
  const b = h("button", { class: "icon", onclick });
  setIcon(b, name, label);
  return b;
}

// Resolves to true once the story has played to its end, or to false if
// something else took over.
export function tell({ title, steps, next = [] }) {
  finish(false);
  const played = new Promise(r => { finish = r; });
  Object.assign(player, { steps, at: -1, pinned: true });
  setAnswer("");
  player.toggle = iconButton("pause", "Pause (space)", toggle);
  player.count = h("span", { class: "count" });
  player.bar = h("i");
  const speed = h("button", { class: "speed", "data-tip": "Playback speed", onclick: () => { player.fast = !player.fast; speed.textContent = player.fast ? "2×" : "1×"; } }, player.fast ? "2×" : "1×");
  $("#story").replaceChildren(
    h("div", { class: "top" },
      player.chapter && h("p", { class: "chapter" }, player.chapter),
      h("h2", {}, title),
      h("div", { class: "controls" },
        iconButton("back", "Previous step (left arrow)", () => jump(player.at - 1)), player.toggle,
        iconButton("next", "Next step (right arrow)", () => jump(player.at + 1)), player.count, speed),
      h("div", { class: "progress" }, player.bar),
      h("div", { class: "segments modes", role: "group", "aria-label": "Show for each step" },
        [["detail", "The data"], ["code", "The code"]].map(([mode, label]) =>
          h("button", { "aria-pressed": player.mode === mode, onclick: e => setMode(mode, e.target) }, label)))),
    h("ol", { class: "steps" }, steps.map((s, i) => h("li", {},
      h("button", { onclick: () => jump(i) }, h("b", {}, s.title), s.us != null && h("small", {}, micros(s.us))),
      h("div", { class: "body" }, h("p", {}, s.text), h("div", { class: "detail" }, s.detail), s.code && codeView(s.code, s.main))))),
    h("div", { class: "after" }, next.map(([label, action], i) =>
      h("button", { class: i === 0 && "primary", onclick: () => { player.chapter = ""; action(); } }, label)),
      h("button", { onclick: () => { begin(); goLive(); idle(); } }, "Back to live")));
  $("#story").dataset.mode = player.mode;
  $("#story").scrollTop = 0;
  run(0);
  return played;
}

document.addEventListener("keydown", e => {
  if (!player.pinned || e.metaKey || e.ctrlKey || e.altKey || e.target.closest?.("input, select, textarea, dialog")) return;
  if (e.key === "ArrowLeft") jump(player.at - 1);
  else if (e.key === "ArrowRight") jump(player.at + 1);
  else if (e.key === " " && !e.target.closest?.("button, summary")) toggle();
  else return;
  e.preventDefault();
});

let idleContent = () => [];
export const setIdle = fn => { idleContent = fn; };
export const idle = () => say(...idleContent());

const pause = ms => new Promise(r => setTimeout(r, player.fast ? ms / 2.5 : ms));
const readingTime = s => player.mode === "code" ? 6000 : Math.max(1500, 34 * s.text.length + 18 * (s.detail?.textContent.length ?? 0));

async function run(from) {
  const token = ++player.token;
  setPlaying(true);
  for (let i = from; i < player.steps.length; i++) {
    await show(i, token);
    if (token !== player.token) return;
    await pause(readingTime(player.steps[i]));
    if (token !== player.token) return;
  }
  setPlaying(false);
  finish(true);
}

function setPlaying(on) {
  player.playing = on;
  if (!player.toggle) return;
  if (on) setIcon(player.toggle, "pause", "Pause (space)");
  else if (player.at >= player.steps.length - 1) setIcon(player.toggle, "again", "Play again (space)");
  else setIcon(player.toggle, "play", "Play (space)");
}

function toggle() {
  if (player.playing) {
    player.token++;
    setPlaying(false);
  } else {
    run(player.at >= player.steps.length - 1 ? 0 : player.at + 1);
  }
}

function jump(i) {
  if (i < 0 || i >= player.steps.length) return;
  const token = ++player.token;
  player.pinned = true;
  show(i, token).then(() => { if (token === player.token) setPlaying(false); });
}

// Unlike scrollIntoView, this never moves the page.
function keepInView(panel, el) {
  const top = el.offsetTop - $(".top", panel).offsetHeight - 12, bottom = el.offsetTop + el.offsetHeight + 12;
  if (panel.scrollTop > top) panel.scrollTo({ top, behavior: "smooth" });
  else if (panel.scrollTop + panel.clientHeight < bottom) panel.scrollTo({ top: Math.min(top, bottom - panel.clientHeight), behavior: "smooth" });
}

// There the panel sits on top of the picture, and only part of it fits.
const narrow = matchMedia("(max-width: 1240px)");
function followOnNarrowScreens(step) {
  const place = (step.hops ?? []).at(-1)?.[0]?.[1] ?? step.now?.[0];
  const el = place && document.querySelector(`#picture [data-place="${CSS.escape(place)}"]`);
  if (!narrow.matches || !el) return;
  const box = el.getBoundingClientRect();
  scrollBy({ top: box.top + Math.min(box.height, 200) / 2 - innerHeight * 0.3, behavior: "smooth" });
}

async function show(i, token) {
  player.at = i;
  $("#story .steps").childNodes.forEach((li, n) => { li.className = n === i ? "now" : n < i ? "done" : ""; });
  keepInView($("#story"), $("#story .steps .now"));
  player.count.textContent = `${i + 1} of ${player.steps.length}`;
  player.bar.style.width = `${100 * (i + 1) / player.steps.length}%`;
  renderPicture(sceneAt(i, false));
  followOnNarrowScreens(player.steps[i]);
  for (const phase of player.steps[i].hops ?? []) {
    await Promise.all(phase.map(([from, to, label]) => send(from, to, label, player.fast ? HOP_MS / 2 : HOP_MS)));
    if (token !== player.token) return;
  }
  renderPicture(sceneAt(i, true));
}
