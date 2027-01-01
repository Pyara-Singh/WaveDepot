# WaveDepot

WaveDepot distributes large software updates to managed machines in schools, labs, and branch offices. Agents exchange verified chunks with peers at the same site and fetch missing chunks from the origin. A coordinator gates stable rollout on pilot readiness and can limit each site's concurrent origin downloads.

**[Run the interactive demo](https://patchferry-demo.onrender.com/)** · No login required

## Try the demo

1. Select **Run interactive demo**. One pilot downloads and verifies an 8 MiB test artifact while five stable agents wait.
2. Once the pilot is staged, select **Release to stable ring** and confirm.
3. Watch all six agents reach **Staged**. The fleet table shows verified chunks per agent, and the overview compares actual origin traffic with six direct downloads.

In a verified hosted run, the origin sent **8 MiB** and peers delivered **40 MiB**, an **83% reduction in origin traffic** compared with 48 MiB of direct downloads. The demo runs real WaveDepot coordinators and agents on loopback inside one Render instance. It uses synthetic agents and measures the delivery mechanism under loopback conditions. Each browser session gets a separate, short-lived fleet, with limits on launches and active runs.

## Architecture

```mermaid
flowchart LR
    P["CLI publisher"] -->|"Artifact and SHA-256 manifest"| C["Coordinator and origin"]
    O["Rollout dashboard"] -->|"Fleet status and promotion"| C
    C -->|"Manifest, peer list, origin fallback"| A["Site A agents"]
    C -->|"Manifest, peer list, origin fallback"| B["Site B agents"]
    A -->|"Verified chunks"| A
    B -->|"Verified chunks"| B
```

- **Publish and verify.** The publisher snapshots the artifact and hashes each chunk and the assembled file. Agents verify chunks from either source, recheck cached chunks on restart, and stage the assembled file after verifying its digest.
- **Discover peers by site.** Agents check in with their site and verified chunks. The coordinator returns eligible, recently seen peers at that site. Agents try peers within a bounded time budget and fall back to the origin after a failed, slow, or invalid transfer.
- **Gate rollout.** All known pilots must be online and staged before promotion. Operators can require specific pilot IDs before they check in. With site waves enabled, each site starts with one seed and admits stable agents in bounded waves once the seed stages. A heartbeat timeout triggers seed replacement and pauses admission until the replacement stages.
- **Protect the origin.** A per-site cap limits concurrent origin chunk responses, including retries and fallback traffic. Agents retry with backoff when a site reaches its cap. The dashboard shows each site's seed, wave, queued agents, and origin usage.

## Run locally

Use Go 1.23 or later. The example uses PowerShell from the repository root and local-only test credentials.

**Terminal 1 — Build, publish, and serve**

```powershell
New-Item -ItemType Directory -Force bin, demo-data | Out-Null
go build -o bin/wavedepot.exe ./cmd/wavedepot
$env:WAVEDEPOT_AGENT_TOKEN = 'local-agent-demo'
$env:WAVEDEPOT_ADMIN_TOKEN = 'local-admin-demo'
[IO.File]::WriteAllBytes((Join-Path $PWD 'demo-data/update.bin'), [byte[]]::new(16MB))
.\bin\wavedepot.exe publish -file demo-data/update.bin -release releases/demo
.\bin\wavedepot.exe serve -release releases/demo -pilot-agents lab-pilot -site-wave-size 2 -site-origin-limit 1
```

**Terminal 2 — Start a pilot**

```powershell
$env:WAVEDEPOT_AGENT_TOKEN = 'local-agent-demo'
.\bin\wavedepot.exe agent -id lab-pilot -site lab -ring pilot -data state/pilot
```

**Terminal 3 — Start a stable agent**

```powershell
$env:WAVEDEPOT_AGENT_TOKEN = 'local-agent-demo'
.\bin\wavedepot.exe agent -id lab-stable -site lab -ring stable -data state/stable
```

Open the [local console](http://127.0.0.1:8080/) and enter `local-admin-demo`. Wait for the pilot to stage, then release to the stable ring. Both copies appear under their agent's `staged/<release-id>/` directory. Use `wavedepot status` or `wavedepot promote` to operate from a terminal with the admin token set.

To repeat the pilot-first rollout, stop the processes with Ctrl+C, publish to a fresh release directory, and point `serve` at it. Restarting with the same release directory preserves promotion.

### Run across a LAN

- Serve the coordinator with `-listen 0.0.0.0:8080 -tls-cert server.pem -tls-key server-key.pem`. Use distinct deployment-specific enrollment and admin tokens.
- Give each agent a unique `-id`, a `-site`, its own `-data` directory, and `-coordinator` pointing to the coordinator's HTTPS address. Set `-listen 0.0.0.0:8090` and allow that peer port within the site's network. Use `-trusted-ca` for a private CA.
- Agents must check in from addresses other agents at the same site can reach. The coordinator uses the source IP it sees and the agent's reported listen port.
- Allow roughly twice the artifact size per agent for its verified chunk cache and staged file. Peer HTTP endpoints are designed for distributable files on a trusted LAN.

## Tests and benchmarks

```powershell
go test -count=1 ./...
go test -count=1 -v -run TestSiteRolloutSlowLink ./e2e
$env:WAVEDEPOT_BENCH_AGENTS = '50'
go test -count=1 -v -run TestCLIEndToEnd ./e2e
Remove-Item Env:WAVEDEPOT_BENCH_AGENTS
```

| Scenario | Direct origin traffic | WaveDepot origin traffic | Reduction |
| --- | ---: | ---: | ---: |
| Hosted demo, 6 agents and an 8 MiB artifact | 48 MiB | 8 MiB | 83% |
| Local loopback benchmark, 50 agents and a 12,583,035-byte artifact | 629,151,750 bytes | 12,583,035 bytes | 98% |

Both totals include the pilot's origin transfer. These runs quantify origin offload on loopback. Completion time depends on link capacity, storage, cache warmup, and load.

The [CLI end-to-end suite](e2e/rollout_test.go) checks actual staged files, authorization, pilot gating, persisted promotion, site separation, corrupt chunks, interrupted peer transfers, resume after process restart, and verified HTTPS. The [site rollout test](e2e/site_rollout_test.go) slows the origin stream and stops the seed during a rollout, then checks replacement, wave admission, and the origin cap. The [hosted demo suite](https://github.com/Pyara-Singh/WaveDepot/tree/infra/render-demo/cmd/hosted-demo) covers visitor isolation, repeat runs, expiry, cleanup, concurrency, rate limits, and failure responses.

## Repository map

| Path | Purpose |
| --- | --- |
| [`cmd/wavedepot`](cmd/wavedepot) | Publisher, coordinator, agent, and operator CLI |
| [`internal/ferry`](internal/ferry) | Artifact verification, peer transfer, rollout policy, and embedded dashboard |
| [`e2e`](e2e) | Process-level tests and origin traffic benchmark |
| [`infra/render-demo` branch](https://github.com/Pyara-Singh/WaveDepot/tree/infra/render-demo) | Render entry point and isolated public demo |

## Deployment scope

Each coordinator serves one release. Promotion and verified files persist on disk, while fleet check-ins, site-wave assignments, and transfer counters are rebuilt or reset after restart. This version uses shared fleet enrollment and operator tokens. The installer is responsible for activation, rollback, and any platform-specific signature checks. The hosted demo and documented benchmarks use loopback. Physical LAN deployment remains unverified.

The dashboard layout draws on the [Tabler Vertical Dashboard demo](https://preview.tabler.io/layout-vertical.html).
