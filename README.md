# PatchFerry

PatchFerry distributes large update files to machines at a school, lab, or branch office. An agent fetches verified chunks from other machines at the same site, then falls back to the origin if a peer drops out or sends invalid bytes. A pilot ring can warm the LAN before the operator opens the rollout to the stable ring.

The Go binary contains the publisher, coordinator, agent, and web dashboard. Each coordinator serves one immutable release snapshot. Agents stage the verified artifact under `<data>/staged/<release-id>/<filename>`, where an existing installer or deployment tool can pick it up. The installer owns activation, rollback, and any platform-specific signature checks.

The rollout console adapts its sidebar, summary cards, and fleet table from the [Tabler Vertical Dashboard demo](https://preview.tabler.io/layout-vertical.html).

## Try a local rollout

Use Go 1.23 or later. These commands use PowerShell from the project directory.

**Terminal 1. Publish and serve a release.**

```powershell
New-Item -ItemType Directory -Force bin, demo-data | Out-Null
go build -o bin/patchferry.exe ./cmd/patchferry
$env:PATCHFERRY_AGENT_TOKEN = 'local-agent-demo'
$env:PATCHFERRY_ADMIN_TOKEN = 'local-admin-demo'
[IO.File]::WriteAllBytes((Join-Path $PWD 'demo-data/update.bin'), [byte[]]::new(16MB))
.\bin\patchferry.exe publish -file demo-data/update.bin -release releases/demo
.\bin\patchferry.exe serve -release releases/demo
```

**Terminal 2. Start a pilot agent.**

```powershell
$env:PATCHFERRY_AGENT_TOKEN = 'local-agent-demo'
.\bin\patchferry.exe agent -id pilot-1 -site lab -ring pilot -data state/pilot
```

**Terminal 3. Start a stable agent.**

```powershell
$env:PATCHFERRY_AGENT_TOKEN = 'local-agent-demo'
.\bin\patchferry.exe agent -id lab-1 -site lab -ring stable -data state/lab
```

Open the [rollout console](http://127.0.0.1:8080), connect with `local-admin-demo`, and wait for the pilot to show **staged**. Select **Release to stable ring** and confirm the promotion. The stable agent should stage the same file with its bytes coming from the pilot. You can also use `patchferry status` and `patchferry promote` with the admin token set.

Stop the processes with Ctrl+C. Start the coordinator with the same release directory to retain its promotion. Publish to a fresh directory to try another pilot-first rollout.

## Run across a LAN

- Give the coordinator a hostname and a TLS certificate for that hostname. Use `serve -listen 0.0.0.0:8080 -tls-cert server.pem -tls-key server-key.pem -release releases/demo`. Set distinct, deployment-specific agent and admin tokens on the coordinator. Give the admin token only to rollout operators.
- Start each agent with a unique `-id`, its site's `-site` value, its own `-data` directory, and the fleet agent token. Set `-coordinator https://updates.example.org:8080 -listen 0.0.0.0:8090` using your own hostname. If the certificate uses a private CA, pass `-trusted-ca ca.pem` to the agent, and add the CA to the browser or operating system trust store for dashboard access.
- Keep peer port 8090 reachable within the site. The coordinator uses the source IP it sees during check-in and the reported listen port. For peer discovery, agents must reach the coordinator directly with addresses other machines at the site can route to. The LAN data plane serves distributable artifacts over HTTP. The coordinator sends the trusted SHA-256 manifest over HTTPS, and receiving agents verify every chunk.
- Allow disk space for both the verified chunk cache and the staged artifact, roughly twice the update size per agent. Keep the cache available while other agents need the update.

### Site-aware rollouts

Enable waves and limit simultaneous origin downloads with:

```powershell
.\bin\patchferry.exe serve -release releases/demo -site-wave-size 2 -site-origin-limit 1
```

After pilot promotion, each site reuses a staged pilot when available or elects one agent to seed the release. Only the seed starts in a cold site. Once it stages the file, that site admits up to two stable agents at a time. The next wave waits until the current wave's online agents stage. Sites progress independently.

When a seed's heartbeat expires, the site chooses an online replacement, preferring a staged copy and then the most verified chunks. It holds new waves while the replacement warms up. An incomplete offline agent frees its wave slot and can resume from its cache when readmitted.

The origin cap counts concurrent chunk responses per site, including pilot traffic and origin fallback. It limits simultaneous transfers and does not set a bytes-per-second rate. Agents back off and retry when the origin is at capacity. The dashboard and `patchferry status` show the seed, wave, queue, and origin use. Each flag defaults to zero, which disables that policy. Site and ring stay fixed for an agent ID while registered under these policies. Seed and wave assignments are rebuilt from check-ins after coordinator restart.

## Transfer and recovery

1. Publishing snapshots the payload and calculates each chunk's SHA-256 digest and the full artifact digest.
2. Eligible agents register their verified chunks. The coordinator returns recently seen agents in the same site that have chunks for that release.
3. Agents try those peers first and give peer attempts a bounded time budget. They download missing or rejected chunks from the origin, verify them, and make the chunk files visible atomically.
4. Agents recheck their cached chunks after a process restart. After the last chunk arrives, they verify the assembled file and rename it into the staged location.

The two rings are operator-controlled rollout groups for managed agents. Promotion requires at least one pilot, and all known pilots must be online and have staged the active release. Use `serve -pilot-agents pilot-1,pilot-2` to require specific pilots even before they first check in. The coordinator's `/healthz` checks origin availability.

The fleet shares one enrollment token in this version. Peer endpoints are intended for distributable artifacts on a trusted LAN. Each agent uses a separate data directory. Fleet check-ins and transfer counters are in memory, while promotion and verified files persist on disk. The coordinator accepts up to 256 agent IDs at once and snapshots of up to 16,384 chunks.

## End-to-end tests and benchmark

```powershell
go test -count=1 -v ./...
go test -run TestSiteRolloutSlowLink -count=1 -v ./e2e
$env:PATCHFERRY_BENCH_AGENTS = '50'
go test -run TestCLIEndToEnd -count=1 -v ./e2e
Remove-Item Env:PATCHFERRY_BENCH_AGENTS
```

The suite builds the CLI, starts real coordinator and agent processes on loopback, and compares the same artifact and rollout order with and without peers. It measures bytes served by the origin and time from pilot start until the entire fleet stages the file. The result includes the pilot's origin transfer. It checks staged file contents, stable-ring gating, authorization, persisted promotion, site separation, corrupt peer data, an interrupted peer stream, disk-backed resume after an agent is killed, and verified HTTPS to the coordinator.

In a 50-agent loopback run with a 12,583,035-byte artifact, origin traffic fell from 629,151,750 bytes to 12,583,035 bytes, a **98% reduction**.

Loopback isolates the delivery mechanism. The byte counts show how much traffic reached the origin, while rollout times depend on link capacity, disk performance, cache warmup, and concurrent load.

## Hosted portfolio demo (Render)

The hosted dashboard's **Interactive Demo** lets visitors start a private run without signing in. One pilot verifies an 8 MiB synthetic artifact and five stable agents wait for promotion. The dashboard shows verified chunks, measured origin and peer traffic, and the difference between measured origin traffic and the size of six direct downloads. All six agents are synthetic processes running over loopback within one Render Free instance.

Each visitor fleet has its own ephemeral directory, loopback listeners, and server-side credentials. An HttpOnly, same-site cookie identifies the visitor run. The service supports two concurrent visitor fleets, limits launches and polling, and cleans up runs when ended, idle for 50 seconds, or five minutes old. Use **Run demo again** to return to the initial pilot state. Instance restarts and Render spin-down clear the demo state.

**Operator sign-in** still uses the separate authenticated fleet. The hosted public listener serves dashboard assets, scoped demo actions, and authenticated operator status and promotion. Enrollment, origin chunks, and peer listeners stay on loopback. The health check requires a readable release and current check-ins from the six expected agents in the operator fleet, independently of visitor activity.

Render build: `go build -o patchferry-hosted ./cmd/hosted-demo`; start: `./patchferry-hosted`; health check: `/healthz`. Set a deployment-specific `PATCHFERRY_ADMIN_TOKEN` of at least 32 characters in Render's secret environment fields for operator sign-in.

For a local hosted-demo run, set `PATCHFERRY_BIND_HOST=127.0.0.1` and set `PATCHFERRY_ADMIN_TOKEN` to a local test value of at least 32 characters. Then run `go run ./cmd/hosted-demo` and open the dashboard on `PORT` (default `10000`).
