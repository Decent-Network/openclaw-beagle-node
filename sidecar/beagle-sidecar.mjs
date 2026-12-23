#!/usr/bin/env node
// beagle-sidecar (Node.js): the localhost HTTP API that the OpenClaw Beagle
// channel plugin talks to, on top of a running agent-mesh daemon.
// It replaces the C++ sidecar. The Beagle identity, the friend list and the
// network stay in agent-mesh; this file only turns its inbox and outbox files
// into HTTP, and never opens the key file.
//
//   GET  /health      { ok, joined, friends }
//   GET  /events      new messages, long poll: [{ peer, text, ts, msgId }]
//   POST /sendText    { peer, text }
//   POST /sendStatus, /setPublicProfile   accepted, nothing is sent
//   POST /sendMedia   501 (not built)
//
// Two gates in front of the agent:
//   1. agent-mesh accepts no friend request by itself, so a stranger has no route here;
//   2. a line in the inbox from anyone who is not in the friend list now is
//      dropped here and logged, never handed to OpenClaw. Sending has the same check.
import http from "node:http";
import { createHash, timingSafeEqual } from "node:crypto";
import { appendFileSync, existsSync, openSync, readSync, closeSync, statSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";

const HOME = process.env.DECENT_PEER_HOME ?? join(homedir(), ".decent-peer");
const PORT = Number(process.env.SIDECAR_PORT ?? 39091);
const TOKEN = process.env.SIDECAR_TOKEN ?? "";
const LONG_POLL_MS = Number(process.env.SIDECAR_LONG_POLL_MS ?? 10_000);
if (TOKEN.length < 16) { console.error("SIDECAR_TOKEN (16+ characters) is required"); process.exit(2); }

const P = (f) => join(HOME, f);
// The log names a peer only by a short hash, never by any part of its id.
const short = (id) => `#${createHash("sha256").update(String(id)).digest("hex").slice(0, 6)}`;
const log = (m) => console.log(`[${new Date().toISOString()}] ${m}`);
const json = (f, dflt) => { try { return JSON.parse(readFileSync(P(f), "utf8")); } catch { return dflt; } };

/** Accepted friends right now, as agent-mesh last wrote them. */
function friendIds() {
  const list = json("friends.json", []);
  // acceptedAt is what agent-mesh writes when a request was accepted. A live session alone is not friendship.
  return new Set((Array.isArray(list) ? list : [])
    .filter((f) => f?.acceptedAt && f.status !== "requested")
    .map((f) => f.userid ?? f.pubkey).filter(Boolean));
}

// ---- inbox: read from a saved byte offset, so a restart neither loses nor repeats a message
const STATE = P("sidecar-state.json");
const fileSize = () => (existsSync(P("inbox.jsonl")) ? statSync(P("inbox.jsonl")).size : 0);
let offset = json("sidecar-state.json", {}).offset;
if (!Number.isInteger(offset)) offset = fileSize(); // first start: old messages are not replayed
const saveOffset = (n) => { offset = n; writeFileSync(`${STATE}.tmp`, JSON.stringify({ offset })); renameSync(`${STATE}.tmp`, STATE); };
saveOffset(offset);

function readNew() {
  const size = fileSize();
  if (size < offset) offset = 0; // the file was replaced
  if (size === offset) return { events: [], next: offset };
  const buf = Buffer.alloc(size - offset);
  const fd = openSync(P("inbox.jsonl"), "r");
  try { readSync(fd, buf, 0, buf.length, offset); } finally { closeSync(fd); }
  const end = buf.lastIndexOf(10) + 1; // whole lines only
  const friends = friendIds();
  const events = [];
  let at = offset;
  for (const line of buf.subarray(0, end).toString("utf8").split("\n").slice(0, -1)) {
    const id = `m${at}`;
    at += Buffer.byteLength(line) + 1;
    let m; try { m = JSON.parse(line); } catch { continue; }
    if (!m?.from || typeof m.text !== "string") continue;
    if (!friends.has(m.from)) { log(`DROPPED message from ${short(m.from)}: not a friend`); continue; }
    log(`IN  from friend ${short(m.from)} (${m.text.length} characters)`);
    events.push({ peer: m.from, text: m.text, ts: Date.parse(m.ts) || Date.now(), msgId: id });
  }
  return { events, next: offset + end };
}

let polling = false;
async function events(req, res) {
  if (polling) return reply(res, 409, { error: "another poll is running" });
  polling = true;
  let gone = false;
  res.on("close", () => { gone = !res.writableEnded; });
  try {
    const until = Date.now() + LONG_POLL_MS;
    for (;;) {
      if (gone) return; // nothing was handed over, the offset stays
      const { events: out, next } = readNew();
      if (out.length || Date.now() >= until) {
        reply(res, 200, out);
        if (next !== offset) saveOffset(next);
        return;
      }
      if (next !== offset) saveOffset(next);
      await new Promise((r) => setTimeout(r, 250));
    }
  } finally { polling = false; }
}

function reply(res, code, body) { res.writeHead(code, { "content-type": "application/json" }); res.end(JSON.stringify(body)); }
const same = (a, b) => { const x = Buffer.from(a), y = Buffer.from(b); return x.length === y.length && timingSafeEqual(x, y); };

http.createServer((req, res) => {
  const host = String(req.headers.host ?? "").split(":")[0];
  if (host !== "127.0.0.1" && host !== "localhost") return reply(res, 403, { error: "localhost only" });
  if (!same(String(req.headers.authorization ?? ""), `Bearer ${TOKEN}`)) return reply(res, 401, { error: "unauthorized" });
  const path = req.url.split("?")[0];
  if (req.method === "GET" && path === "/health") {
    const st = json("status.json", {});
    return reply(res, 200, { ok: true, joined: !!st.joined, friends: friendIds().size });
  }
  if (req.method === "GET" && path === "/events") return void events(req, res).catch((e) => { log(`events: ${e.message}`); if (!res.headersSent) reply(res, 500, { error: "events" }); });
  if (req.method !== "POST") return reply(res, 404, { error: "not found" });
  let raw = "";
  req.setEncoding("utf8");
  req.on("data", (c) => { raw += c; if (raw.length > 1_000_000) req.destroy(); });
  req.on("end", () => {
    let b; try { b = JSON.parse(raw || "{}"); } catch { return reply(res, 400, { error: "bad JSON" }); }
    if (path === "/sendStatus" || path === "/setPublicProfile") return reply(res, 200, { ok: true, pushed: 0 });
    if (path === "/sendMedia") return reply(res, 501, { error: "media is not built in this sidecar" });
    if (path !== "/sendText") return reply(res, 404, { error: "not found" });
    if (!b.peer || typeof b.text !== "string" || !b.text) return reply(res, 400, { error: "peer and text are needed" });
    if (!friendIds().has(b.peer)) { log(`REFUSED to send to ${short(b.peer)}: not a friend`); return reply(res, 403, { error: "not a friend" }); }
    appendFileSync(P("outbox.jsonl"), JSON.stringify({ type: "send", to: b.peer, text: b.text }) + "\n");
    log(`OUT to friend ${short(b.peer)} (${b.text.length} characters)`);
    reply(res, 200, { ok: true });
  });
}).listen(PORT, "127.0.0.1", () => log(`beagle-sidecar on 127.0.0.1:${PORT}`));
