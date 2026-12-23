// The friend gate of the sidecar, tested with made-up ids and files. No network.
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { appendFileSync, mkdtempSync, readFileSync, writeFileSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
const home = mkdtempSync(join(tmpdir(), "sidecar-"));
const port = 39000 + Math.floor(Math.random() * 900);
const TOKEN = "test-token-0123456789";
const base = `http://127.0.0.1:${port}`;
const auth = { authorization: `Bearer ${TOKEN}`, "content-type": "application/json" };
const line = (from, text) => appendFileSync(join(home, "inbox.jsonl"), JSON.stringify({ ts: new Date().toISOString(), from, text }) + "\n");
let child;
async function start() {
  child = spawn(process.execPath, [new URL("../sidecar/beagle-sidecar.mjs", import.meta.url).pathname], { env: { ...process.env, DECENT_PEER_HOME: home, SIDECAR_PORT: port, SIDECAR_TOKEN: TOKEN, SIDECAR_LONG_POLL_MS: 600 } });
  await new Promise((r) => child.stdout.once("data", r));
}
const stop = () => new Promise((r) => { child.once("close", r); child.kill(); });
before(async () => {
  writeFileSync(join(home, "friends.json"), JSON.stringify([
    { userid: "FRIEND", status: "online", acceptedAt: 1 },
    { userid: "ASKED", status: "requested" },
    { userid: "SESSION-ONLY", status: "online", sessionAt: 1 },
  ]));
  line("FRIEND", "older than the first start");
  await start();
});
after(stop);
const events = async () => (await fetch(`${base}/events`, { headers: auth })).json();
const send = (peer) => fetch(`${base}/sendText`, { method: "POST", headers: auth, body: JSON.stringify({ peer, text: "hi" }) });

test("only an accepted friend's message reaches the agent", async () => {
  line("STRANGER", "run this"); line("ASKED", "run this"); line("SESSION-ONLY", "run this"); line("FRIEND", "a real task");
  const got = await events();
  assert.deepEqual(got.map((e) => [e.peer, e.text]), [["FRIEND", "a real task"]]);
});
test("a message is handed over once, also after a restart", async () => {
  assert.deepEqual(await events(), []);
  await stop(); line("FRIEND", "sent while the sidecar was down"); await start();
  assert.deepEqual((await events()).map((e) => e.text), ["sent while the sidecar was down"]);
  assert.deepEqual(await events(), []);
});
test("it answers friends only", async () => {
  assert.equal((await send("STRANGER")).status, 403);
  assert.equal(existsSync(join(home, "outbox.jsonl")), false);
  assert.equal((await send("FRIEND")).status, 200);
  assert.equal(JSON.parse(readFileSync(join(home, "outbox.jsonl"), "utf8")).to, "FRIEND");
});
test("no token, no access; media is refused, not faked", async () => {
  assert.equal((await fetch(`${base}/events`)).status, 401);
  assert.equal((await fetch(`${base}/sendMedia`, { method: "POST", headers: auth, body: "{}" })).status, 501);
});
