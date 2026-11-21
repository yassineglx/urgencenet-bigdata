#!/usr/bin/env node
/**
 * Headless Chromium screenshot utility for authentic UrgenceNet.ma UI evidence.
 *
 * Uses built-in Node.js fetch + WebSocket over Chrome DevTools Protocol (CDP),
 * requiring zero external npm packages.
 *
 * Usage:
 *   node scripts/capture_screenshot.mjs <url> <output.png> [--width 1440] [--height 960] [--minio-login user:pass] [--click-text "lake"] [--wait 2000]
 */

import { spawn } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

function parseArgs(argv) {
  const args = {
    url: "",
    out: "",
    width: 1440,
    height: 960,
    waitMs: 1500,
    minioLogin: null,
    clickText: null,
    fullPage: true,
  };
  const positional = [];
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--width") args.width = Number(argv[++i]);
    else if (a === "--height") args.height = Number(argv[++i]);
    else if (a === "--wait") args.waitMs = Number(argv[++i]);
    else if (a === "--minio-login") args.minioLogin = argv[++i];
    else if (a === "--click-text") args.clickText = argv[++i];
    else if (a === "--no-full-page") args.fullPage = false;
    else positional.push(a);
  }
  [args.url, args.out] = positional;
  if (!args.url || !args.out) {
    console.error("Usage: node scripts/capture_screenshot.mjs <url> <output.png> [options]");
    process.exit(2);
  }
  return args;
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

class CDPClient {
  constructor(wsUrl) {
    this.wsUrl = wsUrl;
    this.nextId = 1;
    this.pending = new Map();
  }

  async connect() {
    this.ws = new WebSocket(this.wsUrl);
    await new Promise((resolve, reject) => {
      this.ws.addEventListener("open", resolve, { once: true });
      this.ws.addEventListener("error", reject, { once: true });
    });
    this.ws.addEventListener("message", (evt) => {
      const msg = JSON.parse(evt.data.toString());
      if (msg.id && this.pending.has(msg.id)) {
        const { resolve, reject } = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        if (msg.error) reject(new Error(JSON.stringify(msg.error)));
        else resolve(msg.result);
      }
    });
  }

  send(method, params = {}) {
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify({ id, method, params }));
    });
  }

  async evalJs(expression) {
    const res = await this.send("Runtime.evaluate", {
      expression,
      awaitPromise: true,
      returnByValue: true,
    });
    if (res.exceptionDetails) {
      throw new Error(`JS error: ${JSON.stringify(res.exceptionDetails)}`);
    }
    return res.result?.value;
  }

  close() {
    if (this.ws) this.ws.close();
  }
}

async function launchChromium(profileDir, port) {
  const proc = spawn(
    "/usr/bin/chromium",
    [
      "--headless=new",
      "--no-sandbox",
      "--disable-gpu",
      "--disable-dev-shm-usage",
      `--remote-debugging-port=${port}`,
      `--user-data-dir=${profileDir}`,
      "about:blank",
    ],
    { stdio: ["ignore", "pipe", "pipe"] }
  );

  for (let i = 0; i < 40; i++) {
    try {
      const r = await fetch(`http://127.0.0.1:${port}/json/list`);
      if (r.ok) {
        const targets = await r.json();
        const page = targets.find((t) => t.type === "page");
        if (page?.webSocketDebuggerUrl) return { proc, wsUrl: page.webSocketDebuggerUrl };
      }
    } catch {
      // keep waiting for browser boot
    }
    await sleep(250);
  }
  proc.kill("SIGKILL");
  throw new Error("Timed out waiting for headless Chromium CDP endpoint");
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const port = 9220 + Math.floor(Math.random() * 700);
  const profileDir = mkdtempSync(join(tmpdir(), "urgencenet-cdp-"));

  const { proc, wsUrl } = await launchChromium(profileDir, port);
  const cdp = new CDPClient(wsUrl);
  try {
    await cdp.connect();
    await cdp.send("Page.enable");
    await cdp.send("Runtime.enable");
    await cdp.send("Emulation.setDeviceMetricsOverride", {
      width: args.width,
      height: args.height,
      deviceScaleFactor: 1,
      mobile: false,
    });

    await cdp.send("Page.navigate", { url: args.url });
    await sleep(args.waitMs);

    if (args.minioLogin) {
      const [user, pass] = args.minioLogin.split(":", 2);
      // Wait for MinIO login inputs to mount
      for (let i = 0; i < 20; i++) {
        const ready = await cdp.evalJs(
          `Boolean(document.querySelector('input[name="accessKey"], input#accessKey, input[type="password"]'))`
        );
        if (ready) break;
        await sleep(300);
      }

      await cdp.evalJs(`(() => {
        const setNative = (el, val) => {
          const setter = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value').set;
          setter.call(el, val);
          el.dispatchEvent(new Event('input', { bubbles: true }));
          el.dispatchEvent(new Event('change', { bubbles: true }));
        };
        const u = document.querySelector('input[name="accessKey"], input#accessKey, input[type="text"]');
        const p = document.querySelector('input[name="secretKey"], input#secretKey, input[type="password"]');
        if (u) setNative(u, ${JSON.stringify(user)});
        if (p) setNative(p, ${JSON.stringify(pass)});
        const btn = document.querySelector('button[type="submit"]');
        if (btn) btn.click();
      })()`);
      await sleep(Math.max(args.waitMs, 2500));

      // Dismiss MinIO Community AGPL license notice modal if shown on first login
      await cdp.evalJs(`(() => {
        const btns = Array.from(document.querySelectorAll('button'));
        const ack = btns.find(b => b.textContent && b.textContent.trim() === 'Acknowledge');
        if (ack) ack.click();
      })()`);
      await sleep(800);
    }

    if (args.clickText) {
      await cdp.evalJs(`(() => {
        const target = ${JSON.stringify(args.clickText)};
        const els = Array.from(document.querySelectorAll('a, button, td, span, div'));
        const el = els.find(e => e.textContent && e.textContent.trim() === target);
        if (el) el.click();
      })()`);
      await sleep(args.waitMs);
    }

    let clip;
    if (args.fullPage) {
      const metrics = await cdp.send("Page.getLayoutMetrics");
      const contentSize = metrics.cssContentSize || metrics.contentSize;
      clip = {
        x: 0,
        y: 0,
        width: Math.max(args.width, Math.ceil(contentSize.width)),
        height: Math.max(args.height, Math.min(Math.ceil(contentSize.height), 4000)),
        scale: 1,
      };
    }

    const shot = await cdp.send("Page.captureScreenshot", {
      format: "png",
      ...(clip ? { clip } : {}),
    });
    writeFileSync(args.out, Buffer.from(shot.data, "base64"));
    console.log(`Saved screenshot: ${args.out}`);
  } finally {
    cdp.close();
    proc.kill("SIGTERM");
    rmSync(profileDir, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
