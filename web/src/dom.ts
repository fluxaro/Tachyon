export type Child = Node | string | number | null | undefined | false;

export function el<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  attrs?: Record<string, string | boolean | undefined> | null,
  ...children: Child[]
): HTMLElementTagNameMap[K] {
  const node = document.createElement(tag);
  if (attrs) {
    for (const [k, v] of Object.entries(attrs)) {
      if (v === undefined || v === false) continue;
      if (v === true) {
        node.setAttribute(k, "");
      } else {
        node.setAttribute(k, v);
      }
    }
  }
  appendChildren(node, children);
  return node;
}

export function appendChildren(parent: Element, children: Child[]): void {
  for (const ch of children) {
    if (ch === null || ch === undefined || ch === false) continue;
    if (typeof ch === "string" || typeof ch === "number") {
      parent.appendChild(document.createTextNode(String(ch)));
    } else {
      parent.appendChild(ch);
    }
  }
}

export function clear(node: Element): void {
  while (node.firstChild) {
    node.removeChild(node.firstChild);
  }
}

export function fmtUSD(microUSD: number): string {
  return "$" + (microUSD / 1_000_000).toFixed(4);
}

export function fmtPct(ratio: number): string {
  return (ratio * 100).toFixed(1) + "%";
}
