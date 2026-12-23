#!/usr/bin/env node
// Prints, live, what happens on the agent's machine. One JSON object per line:
//   agent      the commands and tool calls OpenClaw makes, and what came back (its own transcript, read-only)
//   openshell  the NET, HTTP and DENIED lines of `openshell logs --tail`, unchanged
//   sidecar    messages handed over from Beagle, sent back, or dropped
// Long results are cut and marked with "…", and user ids are replaced by <id>. Nothing else is changed.
import { DatabaseSync } from "node:sqlite";
import { zstdDecompressSync } from "node:zlib";
import { spawn, execFileSync } from "node:child_process";
import { createInterface } from "node:readline";
import { homedir } from "node:os";
const DB = process.env.OPENCLAW_AGENT_DB ?? `${homedir()}/.openclaw/agents/main/agent/openclaw-agent.sqlite`;
const hideIds = (s) => s.replace(/\b[1-9A-Za-z]{43,54}\b/g, "<id>");
const out = (kind, text) => process.stdout.write(JSON.stringify({ t: new Date().toISOString(), kind, text: hideIds(text) }) + "\n");
const cut = (s, n) => (s.length > n ? `${s.slice(0, n)}…` : s);
const lines = (cmd, args, on) => {
  const p = spawn(cmd, args, { stdio: ["ignore", "pipe", "ignore"] });
  createInterface({ input: p.stdout }).on("line", on);
  process.on("exit", () => p.kill());
  return p;
};
for (const s of ["SIGTERM", "SIGINT", "SIGHUP"]) process.on(s, () => process.exit(0));
process.stdout.on("error", () => process.exit(0));

// 1. OpenClaw's transcript
const db = new DatabaseSync(DB, { readOnly: true });
let since = Date.now();
const seen = new Set();
setInterval(() => {
  let rows;
  try { rows = db.prepare("select session_id, seq, event_json, event_zstd, created_at from transcript_events where created_at >= ? order by created_at, seq").all(since - 5000); } catch { return; }
  for (const r of rows) {
    const key = `${r.session_id}/${r.seq}`;
    if (seen.has(key) || r.created_at < since - 5000) continue;
    seen.add(key);
    let e; try { e = JSON.parse(r.event_json ?? zstdDecompressSync(r.event_zstd).toString()); } catch { continue; }
    const m = e.message;
    if (e.type !== "message" || !m || !Array.isArray(m.content)) continue;
    for (const c of m.content) {
      if (c.type === "toolCall") out("agent", c.name === "exec" ? `$ ${c.arguments?.command}` : `${c.name} ${c.arguments?.path ?? c.arguments?.file_path ?? ""}`);
      if (m.role === "toolResult" && c.type === "text") out("result", cut(c.text.trim(), 420));
    }
  }
}, 300);

// 2. OpenShell's log of the running sandbox
let tail = null;
setInterval(() => {
  if (tail) return;
  let name;
  try { name = execFileSync("openshell", ["sandbox", "list"], { encoding: "utf8" }).split("\n").slice(1).find((l) => / Ready/.test(l))?.split(/\s+/)[0]; } catch { return; }
  if (!name) return;
  tail = lines("openshell", ["logs", name, "--tail", "-n", "1", "--source", "sandbox"], (l) => { if (/ NET:| HTTP:|DENIED/.test(l)) out("openshell", l); });
  tail.on("close", () => { tail = null; });
}, 1000);

// 3. the sidecar
lines("journalctl", ["--user", "-u", "beagle-sidecar", "-o", "cat", "-f", "-n", "0"], (l) => out("sidecar", l.replace(/^\[[^\]]*\] /, "")));
