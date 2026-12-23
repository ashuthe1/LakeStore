export const $ = (sel, root = document) => root.querySelector(sel);

export function h(tag, props = {}, ...children) {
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

export const flatten = children => children.flat(Infinity).filter(c => c != null && c !== false && c !== "")
  .map(c => c instanceof Node ? c : String(c));

export const num = n => Number(n ?? 0).toLocaleString("en-US");
export const plural = (n, one, many = one + "s") => `${num(n)} ${n === 1 ? one : many}`;
export const percent = (a, b) => b ? `${(100 * a / b).toFixed(a === b ? 0 : 1)}%` : "–";

export function bytes(n) {
  for (const unit of ["B", "KB", "MB"]) {
    if (n < 1024) return `${unit === "B" ? n : n.toFixed(1)} ${unit}`;
    n /= 1024;
  }
  return `${n.toFixed(2)} GB`;
}

export const micros = us => us < 1000 ? `${Math.round(us)} µs` : `${(us / 1000).toFixed(us < 10000 ? 2 : 1)} ms`;
export const clock = ts => new Date(ts).toLocaleTimeString("en-GB") + "." + String(ts % 1000).padStart(3, "0");
export const join = list => list.length < 2 ? list.join("") : `${list.slice(0, -1).join(", ")} and ${list.at(-1)}`;
export const meter = (value, max) =>
  h("div", { class: "meter" }, h("i", { style: { width: `${Math.min(100, 100 * value / max)}%` } }));

// Keys starting with a zero byte are the server's own. The only one holds the
// applied index as a big-endian number.
export const isInternal = key => key.startsWith("\0");
export const showKey = key => isInternal(key) ? "(internal: applied index)" : key;
export const showValue = e => isInternal(e.key)
  ? num([...e.value].reduce((n, c) => n * 256 + c.charCodeAt(0), 0)) : e.value ?? "";

export function initTips() {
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
}
