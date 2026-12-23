// Shows the functions a step runs, cut from the source this server was built
// from (/api/code).
import { $, h } from "./util.js";
import { getJSON } from "./cluster.js";

const AROUND = 2; // lines shown around each important one
let functions = null;
const load = async () => functions ??= await getJSON("/api/code");

const TOKENS = /(\/\/.*$)|("(?:[^"\\]|\\.)*"|`[^`]*`|'(?:[^'\\]|\\.)*')|\b(func|return|if|else|for|range|switch|case|default|break|continue|go|defer|select|var|const|type|struct|nil|true|false|while|do|new|delete|nullptr|auto|void|bool|int|static|template|class|public|private|using|std)\b/gm;

function highlight(line) {
  const out = [];
  let last = 0;
  for (const m of line.matchAll(TOKENS)) {
    out.push(line.slice(last, m.index), h("span", { class: m[1] ? "comment" : m[2] ? "string" : "keyword" }, m[0]));
    last = m.index + m[0].length;
  }
  return [...out, line.slice(last)];
}

const line = (n, text, marked) => h("div", { class: marked ? "line marked" : "line" }, h("i", {}, n), h("span", {}, highlight(text)));

function excerpt(f) {
  const lines = f.code.split("\n"), wanted = new Set([f.line]);
  for (const m of f.marks) for (let n = m - AROUND; n <= m + AROUND; n++) if (n >= f.line && n < f.line + lines.length) wanted.add(n);
  const shown = [...wanted].sort((a, b) => a - b);
  // Half the indentation is enough in a narrow column.
  const tighten = text => {
    const [space] = text.match(/^\s*/), depth = space.includes("\t") ? space.length : space.length / 4;
    return "  ".repeat(Math.max(0, Math.floor(depth) - base)) + text.slice(space.length);
  };
  const base = Math.floor(lines[0].match(/^ */)[0].length / 4);
  return shown.flatMap((n, i) => [
    i > 0 && n > shown[i - 1] + 1 && h("div", { class: "gap" }, "⋯"),
    line(n, tighten(lines[n - f.line]), f.marks.includes(n)),
  ]).filter(Boolean);
}

function openWhole(f) {
  const dialog = $("#file");
  $("h2", dialog).textContent = `${f.name} in ${f.file}`;
  $(".body", dialog).replaceChildren(h("div", { class: "source" },
    f.code.split("\n").map((text, i) => line(f.line + i, text.replaceAll("\t", "  "), f.marks.includes(f.line + i)))));
  dialog.showModal();
  $(".marked", dialog)?.scrollIntoView({ block: "center" });
}

// The calls of one step, in order. The one doing the actual work opens first,
// which is the last unless main says otherwise.
export function codeView(ids, main = ids.at(-1)) {
  const box = h("div", { class: "code" });
  const show = i => {
    const f = functions[ids[i]];
    box.replaceChildren(
      h("ol", { class: "calls" }, ids.map((id, n) => h("li", {}, h("button", { "aria-pressed": n === i, onclick: () => show(n) }, functions[id].name)))),
      h("p", { class: "where" }, h("small", {}, `${f.file}, line ${f.line}`), h("button", { onclick: () => openWhole(f) }, "Whole function")),
      h("div", { class: "source" }, excerpt(f)));
  };
  load().then(() => show(ids.indexOf(main))).catch(e => box.replaceChildren(h("p", { class: "bad" }, `Can't load the code: ${e.message}`)));
  return box;
}
