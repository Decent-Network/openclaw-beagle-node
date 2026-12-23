#!/usr/bin/env node
// Loopback proxy in front of an Ollama host. Two jobs:
//  1. one request at a time (the GPU is shared);
//  2. write Ollama's own timings of every chat call to a JSONL file.
// No prompt or answer text is ever written.
import http from "node:http";
import { appendFileSync } from "node:fs";
const target = new URL(process.env.OLLAMA_TARGET ?? "http://127.0.0.1:11434");
const port = Number(process.env.METER_PORT ?? 11500);
const log = process.env.METER_LOG ?? "./gpu.jsonl";
const sec = (ns) => Math.round((ns ?? 0) / 1e6) / 1000;
let queue = Promise.resolve();
const READ_ONLY = /^\/api\/(chat|generate|tags|show|version|ps)$/;

function forward(req, res, body) {
  return new Promise((done) => {
    const t0 = Date.now();
    let settled = false;
    const finish = () => { if (!settled) { settled = true; done(); } };
    const up = http.request({ host: target.hostname, port: target.port, path: req.url, method: req.method,
      headers: { ...req.headers, host: target.host, "content-length": body.length } }, (r) => {
      res.writeHead(r.statusCode, r.headers);
      let tail = "";
      r.on("data", (c) => { tail = (tail + c).slice(-200_000); res.write(c); });
      r.on("end", () => {
        res.end();
        if (/chat|generate/.test(req.url)) {
          const last = tail.trim().split("\n").pop();
          try {
            const j = JSON.parse(last);
            appendFileSync(log, JSON.stringify({ ts: new Date().toISOString(), model: j.model, prompt_tokens: j.prompt_eval_count,
              output_tokens: j.eval_count, load_s: sec(j.load_duration), prompt_s: sec(j.prompt_eval_duration),
              eval_s: sec(j.eval_duration), total_s: sec(j.total_duration) }) + "\n");
          } catch { appendFileSync(log, JSON.stringify({ ts: new Date().toISOString(), unparsed: true, wall_s: (Date.now() - t0) / 1000 }) + "\n"); }
        }
        finish();
      });
      r.on("error", finish);
      r.on("close", finish);
    });
    up.on("error", (e) => { if (!res.headersSent) res.writeHead(502); res.end(String(e.message)); finish(); });
    res.on("close", () => { if (!res.writableEnded) { appendFileSync(log, JSON.stringify({ ts: new Date().toISOString(), aborted: true, wall_s: (Date.now() - t0) / 1000 }) + "\n"); up.destroy(); finish(); } });
    up.end(body);
  });
}

http.createServer((req, res) => {
  const chunks = [];
  req.on("data", (c) => chunks.push(c));
  req.on("end", () => {
    if (!READ_ONLY.test(req.url.split("?")[0])) { res.writeHead(403); return res.end("only chat and read-only calls are passed on"); }
    const run = () => forward(req, res, Buffer.concat(chunks));
    if (/chat|generate/.test(req.url)) queue = queue.then(run, run); else run();
  });
}).listen(port, "127.0.0.1", () => console.log(`ollama-meter on 127.0.0.1:${port}`));
