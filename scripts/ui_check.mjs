/* Headless check of the page's JS logic (stop-word parsing + SSE handling).

Uses only Node built-ins: a tiny DOM/EventSource stub executes the page script
against the real gateway.  Run with the server already listening.

    node scripts/ui_check.mjs http://127.0.0.1:8099
*/

import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const BASE = process.argv[2] || "http://127.0.0.1:8099";
const here = dirname(fileURLToPath(import.meta.url));
const html = readFileSync(join(here, "..", "app", "static", "index.html"), "utf8");
const script = html.match(/<script>([\s\S]*?)<\/script>/)[1];

// ---------- minimal DOM ----------
const elements = new Map();
function makeElement(tag = "div") {
  const el = {
    tag,
    children: [],
    listeners: {},
    _html: "",
    _text: "",
    classList: {
      _set: new Set(),
      add(c) { this._set.add(c); },
      remove(c) { this._set.delete(c); },
      toggle(c, on) { on === undefined ? (this._set.has(c) ? this._set.delete(c) : this._set.add(c)) : on ? this._set.add(c) : this._set.delete(c); },
      contains(c) { return this._set.has(c); },
    },
    style: {},
    title: "",
    value: "",
    disabled: false,
    get className() { return [...this.classList._set].join(" "); },
    set className(v) { this.classList._set = new Set(v.split(/\s+/).filter(Boolean)); },
    get innerHTML() { return this._html; },
    set innerHTML(v) {
      this._html = String(v);
      // Approximate the rendered text, like a real DOM would.
      this._text = this._html
        .replace(/<[^>]*>/g, "")
        .replace(/&amp;/g, "&")
        .replace(/&lt;/g, "<")
        .replace(/&gt;/g, ">")
        .replace(/&quot;/g, '"')
        .replace(/&#39;/g, "'");
    },
    get textContent() { return this._text; },
    set textContent(v) { this._text = String(v); this._html = String(v); },
    appendChild(child) { this.children.push(child); return child; },
    addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); },
    dispatch(type, event = {}) { for (const fn of this.listeners[type] || []) fn(event); },
    querySelector(sel) {
      const cls = sel.replace(/^\./, "");
      if (!this._stubs) this._stubs = {};
      if (this._stubs[cls]) return this._stubs[cls];
      const child = makeElement();
      this._stubs[cls] = child;
      return child;
    },
    getBoundingClientRect() { return { top: 10, bottom: 10 }; },
    scrollIntoView() {},
    focus() {},
  };
  return el;
}

const ids = {};
for (const id of ["jobs", "prompt", "stopwords", "start", "clear", "queueInfo", "notice", "toast"]) {
  ids[id] = makeElement();
  elements.set(id, ids[id]);
}
globalThis.document = {
  getElementById: (id) => ids[id] || makeElement(),
  createElement: (tag) => makeElement(tag),
};
globalThis.window = { addEventListener() {}, innerHeight: 900 };
globalThis.setInterval = () => 0;  // no background polling in this harness

// ---------- EventSource over fetch ----------
class StubEventSource {
  static CLOSED = 2;
  static instances = [];
  constructor(url) {
    this.url = url;
    this.readyState = 0;
    this.listeners = {};
    this.lastEventId = "";
    StubEventSource.instances.push(this);
    this._run();
  }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  close() { this.readyState = StubEventSource.CLOSED; this._closed = true; }
  _emit(type, data, id) {
    if (this._closed) return;
    this.lastEventId = id;
    for (const fn of this.listeners[type] || []) fn({ data, lastEventId: id, type });
  }
  async _run() {
    try {
      this.readyState = 1;
      const resp = await fetch(BASE + this.url);
      const reader = resp.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        let idx;
        while ((idx = buffer.indexOf("\n\n")) !== -1) {
          const frame = buffer.slice(0, idx);
          buffer = buffer.slice(idx + 2);
          let type = "message", data = "", id = "";
          for (const line of frame.split("\n")) {
            if (line.startsWith("event: ")) type = line.slice(7);
            else if (line.startsWith("data: ")) data += line.slice(6);
            else if (line.startsWith("id: ")) id = line.slice(4);
          }
          if (!data) continue;
          this._emit(type, data, id);
        }
      }
    } catch (err) {
      for (const fn of this.listeners.error || []) fn({});
    }
  }
}
globalThis.EventSource = StubEventSource;

// ---------- run the page script ----------
const realFetch = globalThis.fetch;
const calls = [];
globalThis.fetch = (url, opts) => {
  calls.push({ url: String(url), opts });
  return realFetch(url.startsWith("http") ? url : BASE + url, opts);
};

new Function(script)();

function assert(cond, message) {
  if (!cond) throw new Error("FAIL: " + message);
  console.log("PASS  " + message);
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function main() {
  ids.prompt.value = "我想申请退款";
  ids.stopwords.value = "工作日\n银行";
  ids.start.dispatch("click");
  await sleep(300);

  assert(ids.jobs.children.length === 1, "页面创建了一条任务卡片");
  const card = ids.jobs.children[0];
  const output = card.querySelector(".output");
  const badge = card.querySelector(".badge");
  const meta = card.querySelector(".meta");

  // Wait for the stream to finish.
  for (let i = 0; i < 100 && !/自然结束|已停止/.test(badge.textContent); i++) {
    await sleep(50);
  }
  assert(/已停止（命中停词）/.test(badge.textContent), "卡片显示命中停词");
  assert(!output.textContent.includes("工作日") &&
         !output.textContent.includes("银行"), "正文不含停词");
  assert(!output.innerHTML.includes("工作日") &&
         !output.innerHTML.includes("银行"), "页面 DOM 里也没有停词文字");
  assert(output.textContent.length > 0, "正文有可用内容");
  assert(countOccurrences(output.textContent, "您好") === 1, "同一段正文只显示一次");
  assert(meta.innerHTML.includes("命中停词"), "元信息标出命中的停词");
  console.log("     输出:", JSON.stringify(output.textContent));

  // Pause mid-generation on a longer reply, resume, compare with a full run.
  ids.prompt.value = "物流";
  ids.stopwords.value = "";
  calls.length = 0;
  ids.start.dispatch("click");
  await sleep(200);
  const second = ids.jobs.children[1];
  const out2 = second.querySelector(".output");
  const pauseBtn = second.querySelector(".pause");

  // Pause once some text has arrived.
  for (let i = 0; i < 60 && out2.textContent.length === 0; i++) await sleep(20);
  pauseBtn.dispatch("click");
  await sleep(120);
  const pausedLen = out2.textContent.length;
  const badge2 = second.querySelector(".badge");
  assert(/暂停接收/.test(badge2.textContent), "暂停后状态显示为暂停接收");
  const generatedWhilePaused = second.querySelector(".meta").innerHTML;
  await sleep(700);
  const stillSame = out2.textContent.length === pausedLen;
  assert(stillSame, "暂停期间页面不再新增正文");
  assert(/服务端已生成/.test(second.querySelector(".meta").innerHTML),
    "暂停期间能看出后台仍在生成");

  pauseBtn.dispatch("click");
  for (let i = 0; i < 150 && !/自然结束/.test(badge2.textContent); i++) await sleep(30);
  assert(/自然结束/.test(badge2.textContent), "恢复接收后任务自然结束");
  const pausedText = out2.textContent;
  pauseBtn.dispatch("click");

  // Reference: same prompt with no pause.
  ids.start.dispatch("click");
  await sleep(200);
  const third = ids.jobs.children[2];
  const out3 = third.querySelector(".output");
  const badge3 = third.querySelector(".badge");
  for (let i = 0; i < 150 && !/自然结束/.test(badge3.textContent); i++) await sleep(30);
  assert(out3.textContent === pausedText,
    `暂停前后拼出的正文一致 (${pausedText.length} vs ${out3.textContent.length})`);
  assert((out2.textContent.match(/您好/g) || []).length === 1, "正文没有重复片段");

  // Queueing: two jobs; the second one waits and then completes.
  ids.start.dispatch("click");
  await sleep(50);
  ids.start.dispatch("click");
  await sleep(150);
  const a = ids.jobs.children[3];
  const b = ids.jobs.children[4];
  assert(/排队|生成中/.test(b.querySelector(".badge").textContent), "第二条在排队或刚开始");
  for (let i = 0; i < 300; i++) {
    const ca = a.querySelector(".badge").textContent;
    const cb = b.querySelector(".badge").textContent;
    if (/自然结束|已停止/.test(ca) && /自然结束|已停止/.test(cb)) break;
    await sleep(30);
  }
  assert(/自然结束/.test(a.querySelector(".badge").textContent), "第一条完成");
  assert(/自然结束/.test(b.querySelector(".badge").textContent), "第二条随后完成");

  console.log("ALL UI CHECKS PASS");
}

function countOccurrences(haystack, needle) {
  let count = 0, index = 0;
  while ((index = haystack.indexOf(needle, index)) !== -1) { count++; index += needle.length; }
  return count;
}

main().catch((err) => {
  console.error(err.stack || err.message);
  process.exit(1);
});
