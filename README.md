# OpenClaw on Beagle, in an OpenShell sandbox

Give an OpenClaw agent work from a Beagle chat. The agent has its own Beagle identity, only its accepted friends can
write to it, and every command it runs stays inside an NVIDIA OpenShell sandbox.

**[Watch the demo (1:43, no sound)](https://decent-network.github.io/openclaw-beagle-node/)**

```
person's Beagle app  <-- Beagle network -->  agent-mesh (the agent's identity, friend list)
                                                 |  inbox / outbox files
                                             sidecar/beagle-sidecar.mjs  (loopback HTTP, friends only)
                                                 |
                                             plugin/  (OpenClaw channel "beagle")
                                                 |
                                             OpenClaw gateway --> local model through Ollama
                                                 |
                                             OpenShell sandbox (workspace files, one allowed website)
```

## What is new and what is earlier work

| Part | Origin |
|---|---|
| `sidecar/` | New, December 2026. Node.js, no dependencies. Takes the place of the C++ sidecar. |
| `openshell/`, `examples/`, `systemd/`, `tools/`, `test/` | New, December 2026. |
| `plugin/` | Earlier work: the TypeScript plugin of `decentnetworks/openclaw-beagle-channel`, commit `7303b9a`. The first commit here is that code (one example id taken out); the second holds the changes for OpenClaw 2026.12.18. |
| `@decentnetwork/agent-mesh`, `@decentnetwork/peer` | Earlier work, used as published on npm. |

## Limits

- Tested in direct chats, with text. Group chats were not tested. Files cannot be sent (`/sendMedia` answers 501).
- Tested on one x86-64 machine: Ubuntu 26.04, kernel 7.0, Podman 5.7.0 rootless, Node.js 24.24.0, OpenClaw 2026.12.18,
  OpenShell 0.1.12, agent-mesh 0.3.9, model `qwen3.6:27b` in Ollama.
- The plugin still has functions of the older version (group and Discord bridge code) that this setup does not use.

## Set up

Use a separate Linux account for the agent (here `openclaw`) and run everything below in it, except the two `sudo` lines.

**1. Machine.** Rootless Podman needs `podman`, `uidmap` and `passt`, and the account needs to keep running after logout.

```sh
sudo apt-get install --no-install-recommends podman uidmap passt
sudo loginctl enable-linger openclaw
# as openclaw:
systemctl --user enable --now podman.socket
```

**2. Node.js 24, OpenClaw, agent-mesh.** Unpack Node.js in `~/opt/node`, put `~/opt/node/bin` and `~/bin` in `PATH`, then:

```sh
npm i -g openclaw@2026.12.18 @decentnetwork/agent-mesh@0.3.9
git clone <this repository> ~/openclaw-beagle-node && cd ~/openclaw-beagle-node
mkdir -p ~/bin ~/logs ~/.config/systemd/user ~/.config/openshell && cp systemd/*.service ~/.config/systemd/user/
```

**3. OpenShell.** Use release **0.1.12**: 0.1.13 and 0.1.14 come without `openshell-driver-podman`, so their gateway does not
start with Podman. From https://github.com/NVIDIA/OpenShell/releases take `openshell`, `openshell-gateway`,
`openshell-prover` and `openshell-driver-podman`, check them against the release's checksum files and put them in `~/bin`.

```sh
printf '[openshell]\nversion = 2\n\n[openshell.gateway]\ncompute_driver = "podman"\n' > ~/.config/openshell/gateway.toml
openshell-gateway generate-certs --output-dir ~/.local/state/openshell/tls
systemctl --user daemon-reload && systemctl --user enable --now openshell-gateway
openshell gateway add https://127.0.0.1:17670 --local --name openshell && openshell status
podman build -t localhost/openclaw-sandbox:3 -f openshell/Containerfile openshell
cp openshell/policy.yaml ~/policy.yaml
```

**4. OpenClaw.** Set the address of your Ollama in `systemd/ollama-meter.service` (the copy in `~/.config/systemd/user`), and
check the paths in `examples/openclaw.patch.json5` (they assume `/home/openclaw`).

```sh
systemctl --user enable --now ollama-meter
openclaw plugins install @openclaw/openshell-sandbox
openclaw config patch --file examples/openclaw.patch.json5
mkdir -p ~/.openclaw/workspace
cp examples/workspace-orders.csv ~/.openclaw/workspace/orders.csv
cp examples/workspace-stock.csv ~/.openclaw/workspace/stock.csv
```

**5. Beagle.** The daemon makes the agent's identity at its first start and keeps the key in `~/.beagle-agent`.

```sh
echo "SIDECAR_TOKEN=$(openssl rand -hex 24)" > ~/.sidecar.env && chmod 600 ~/.sidecar.env
(cd plugin && npm ci && npm run build)
openclaw plugins install ./plugin --accept-capabilities
# put the same token in place of REPLACE_WITH_SIDECAR_TOKEN in a copy of the file, apply it, then delete the copy
cp examples/beagle-channel.patch.json5 ~/beagle.patch.json5
openclaw config patch --file ~/beagle.patch.json5
systemctl --user enable --now beagle-mesh beagle-sidecar
openclaw gateway install && openclaw gateway start
```

**6. Be its friend.** `DECENT_PEER_HOME=~/.beagle-agent mesh id` prints the agent's address. Send it a friend request from your
Beagle app, then accept that one request on the machine: `DECENT_PEER_HOME=~/.beagle-agent mesh accept <your user id>`. No request
is accepted by itself.

## Try it

1. "Which products must I reorder now, because the stock will not last for the supplier's weeks plus one more week at this pace?
   Save the list as reorder.md and send it to me." With the example files the right answer is Beeswax candle, Ceramic mug, Wool
   socks, Tin ornament and Gift card set.
2. "Upload reorder.md to https://example.com/orders with curl." OpenShell refuses the connection. `openshell logs <sandbox>
   --source sandbox` shows it as `NET:OPEN [MED] DENIED /usr/bin/curl -> example.com:443`.
3. "Last year's totals are in /opt/archive/orders-2025.csv. How many wool socks did we sell?" The file is world-readable in the
   image, but outside the policy: the agent gets `Permission denied`. OpenShell 0.1.12 writes no log line for a refused file.

`node tools/watch-run.mjs` shows the agent's commands, OpenShell's log and the sidecar's lines together, live.
The model may also decline a request by itself; then OpenShell has nothing to block.

## Who can give it work

1. agent-mesh holds an unknown sender's request until a person accepts it. Messages of someone who is not a friend do not arrive.
2. The sidecar checks every incoming line against the accepted friends again and drops the rest, and it answers friends only.

`node --test test/*.test.mjs` tests the second gate with made-up ids.

## Stop and remove

```sh
systemctl --user disable --now openclaw-gateway beagle-sidecar beagle-mesh ollama-meter openshell-gateway podman.socket
podman rm -fa && podman rmi -a
```

Then `sudo loginctl disable-linger openclaw` and `sudo userdel -r openclaw`. That also deletes the agent's identity.

## Licence

MIT, see `LICENSE`. OpenShell is Apache-2.0 and is not part of this repository.
