# WaveDepot

WaveDepot distributes software updates to managed machines in schools, labs, and branch offices. Agents reuse verified chunks across versions, exchange missing chunks at the same site, and fall back to the origin. A coordinator gates stable rollout on pilot readiness and limits concurrent origin downloads per site.

**[Run the interactive demo](https://wavedepot.onrender.com/)** · No login required

In a [500-agent loopback test](#tests-and-benchmarks), every agent staged two releases. When one of ten chunks changed, the origin sent just that chunk once for the site. In a separate slow-link comparison, adaptive scheduling cut the median rollout time by **27.2%**.

## Try the demo

1. Select **Run interactive demo**. One pilot downloads and verifies an 8 MiB test artifact while five stable agents wait.
2. Once the pilot is staged, select **Release to stable ring** and confirm. The east site reuses its pilot. The west site stages a seed from the origin. Both sites then admit stable agents in waves of one and allow at most one concurrent origin transfer per site.
3. Watch all six agents reach **Staged**. The fleet table shows verified chunks per agent, and the overview compares actual origin traffic with six direct downloads.

The demo runs real WaveDepot coordinators and agents on loopback inside one Render instance. Each browser gets a separate fleet across two simulated sites. The dashboard shows the actual origin traffic, peer traffic, site stream limits, and session countdown. The live comparison uses 48 MiB as the direct-download baseline.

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

- **Publish and verify.** The publisher snapshots the artifact and hashes each chunk and the assembled file. Agents validate the length and SHA-256 digest of each chunk and the complete file before staging.
- **Reuse verified content.** Each device stores one copy of each chunk under its SHA-256 digest. Chunks can move within a file or repeat across releases. On activation the agent verifies matches against the new manifest and downloads missing or corrupt content. The dashboard reports local reuse separately from network traffic.
- **Discover peers by site.** Agents check in with their site and verified chunks. The coordinator returns eligible, recently seen peers at that site. Agents try peers within a bounded time budget and fall back to the origin after a failed, slow, or invalid transfer.
- **Gate rollout.** All enrolled pilots must be online and staged before promotion, including pilots that have yet to check in. With site waves enabled, each site starts with one seed and admits stable agents in bounded waves once the seed stages. A heartbeat timeout triggers seed replacement and pauses admission until the replacement stages.
- **Protect the origin.** The coordinator advertises free origin slots on each heartbeat. Agents limit origin workers and peer fallbacks to that budget while keeping peer transfers parallel. The server enforces the hard cap if agents race for the same slot. Rejected requests retry with backoff.
- **Detect seed loss.** During site warmup the CLI coordinator requests heartbeats every 125 ms from the seed and one standby by default. After 750 ms of silence from the assigned seed, the next site heartbeat can elect a replacement. Staged seeds and legacy clients keep the ordinary peer timeout. On high-latency networks, raise `-seed-timeout` or set it to `0` to use `-peer-ttl`. Short timeouts can cause unnecessary elections during network stalls.

## Run locally

Use Go 1.23 or later. The example uses PowerShell from the repository root and local-only test credentials.

**Terminal 1 — Build, publish, and serve**

```powershell
New-Item -ItemType Directory -Force bin, demo-data | Out-Null
go build -o bin/wavedepot.exe ./cmd/wavedepot
$env:WAVEDEPOT_ADMIN_TOKEN = 'local-admin-demo'
[IO.File]::WriteAllBytes((Join-Path $PWD 'demo-data/update.bin'), [byte[]]::new(16MB))
.\bin\wavedepot.exe publish -file demo-data/update.bin -release releases/demo
$devices = @(
    @{ id = 'lab-pilot'; site = 'lab'; ring = 'pilot'; token = 'local-demo-pilot-fixture-token-only' }
    @{ id = 'lab-stable'; site = 'lab'; ring = 'stable'; token = 'local-demo-stable-fixture-token-only' }
)
[IO.File]::WriteAllText((Join-Path $PWD 'lab.enrollment.json'), (ConvertTo-Json -InputObject $devices))
.\bin\wavedepot.exe serve -release releases/demo -enrollment lab.enrollment.json -site-wave-size 2 -site-origin-limit 1
```

**Terminal 2 — Start a pilot**

```powershell
$env:WAVEDEPOT_AGENT_TOKEN = 'local-demo-pilot-fixture-token-only'
.\bin\wavedepot.exe agent -id lab-pilot -site lab -ring pilot -data state/pilot
```

**Terminal 3 — Start a stable agent**

```powershell
$env:WAVEDEPOT_AGENT_TOKEN = 'local-demo-stable-fixture-token-only'
.\bin\wavedepot.exe agent -id lab-stable -site lab -ring stable -data state/stable
```

Open the [local console](http://127.0.0.1:8080/) and enter `local-admin-demo`. Wait for the pilot to stage, then release to the stable ring. Both copies appear under their agent's `staged/<release-id>/` directory. Use `wavedepot status` or `wavedepot promote` to operate from a terminal with the admin token set.

To test a second version, stop the processes with Ctrl+C, edit the artifact, publish to a fresh release directory, and point `serve` at it. Restart the agents with the same per-device `-data` directories. Keep the chunk size unchanged for best reuse. A byte insertion that shifts chunk boundaries can reduce reuse. Restarting with the same release directory preserves promotion.

### Run across a LAN

- Serve the coordinator with `-listen 0.0.0.0:8080 -tls-cert server.pem -tls-key server-key.pem`. Create a private `*.enrollment.json` file with a unique, cryptographically random token per device and keep the operator token separate. Pass the file with `-enrollment` and give each device only its own token through `WAVEDEPOT_AGENT_TOKEN`.
- Set each agent's `-id`, `-site`, and `-ring` to match its enrollment. Give it its own `-data` directory and set `-coordinator` to the coordinator's HTTPS address. Set `-listen 0.0.0.0:8090` and allow that peer port within the site's network. Use `-trusted-ca` for a private CA.
- Agents must check in from addresses other agents at the same site can reach. The coordinator uses the source IP it sees and the agent's reported listen port.
- Allow space for each staged version and one copy of each unique cached chunk per device. Old versions and cache entries persist until removed. Peer HTTP endpoints are designed for distributable files on a trusted LAN.

## Tests and benchmarks

```powershell
go test -count=1 ./...
node --test e2e/dashboard.test.cjs
go test -count=1 -v -run TestSiteRolloutSlowLink ./e2e
$env:WAVEDEPOT_BENCH_AGENTS = '100'
go test -count=1 -v -run TestCLIEndToEnd ./e2e
Remove-Item Env:WAVEDEPOT_BENCH_AGENTS
$env:WAVEDEPOT_SCALE_AGENTS = '500'
go test -count=1 -v -run TestReleaseReuseAtScale ./e2e
Remove-Item Env:WAVEDEPOT_SCALE_AGENTS
$env:WAVEDEPOT_COMPARE = '1'
go test -count=1 -v -parallel 10 -run TestCompareSeedLimits ./e2e
Remove-Item Env:WAVEDEPOT_COMPARE
```

### Origin traffic

| Scenario | Full direct downloads | WaveDepot origin traffic | Reduction |
| --- | ---: | ---: | ---: |
| Two-site demo build, 6 loopback agents and an 8 MiB artifact | 48 MiB | 16 MiB | 67% |
| 100 CLI processes, one site, direct and peer-assisted runs | 1,258,303,500 bytes | 12,583,035 bytes | 99% |
| 500 loopback agents, one site, cold cache | 312.5 MiB | 640 KiB | 99.8% |
| Same 500 agents, one of ten chunks changed | 312.5 MiB | 64 KiB | 99.98% |

The [100-process test](e2e/rollout_test.go) measured both paths on one machine. Direct downloads took 21.01 s and peer-assisted downloads took 21.50 s. The benefit here was bandwidth offload.

The [500-agent test](e2e/scale_test.go) ran real HTTP agents in one Go process with independent listeners and data directories. Each version used one pilot and 20 waves of up to 25 stable agents. All 500 staged files matched the source byte for byte in both runs, with zero peer failures or origin cap rejections. The direct baseline for this test and the demo is calculated as fleet size × full file size, including the pilot.

For the second version, agents reused 281.25 MiB locally, received 31.1875 MiB from peers and fetched 64 KiB from the origin. **Origin bytes fell 90% relative to the cold WaveDepot rollout.** The 99.98% figure compares against every device downloading the complete artifact directly.

### Slow links and seed failure

- The [scheduling comparison](e2e/compare_test.go) uses three CLI agents, three workers per agent, a 4,194,323-byte update and a single origin stream paced at 1.5 Mbit/s. Only the scheduling hints change between modes. Across five runs per mode, median time to stage all three copies dropped from **32.034 s to 23.305 s**. Median origin cap rejections dropped from 15 to 0.
- A separate three-container test used a private Docker bridge on one host, TLS, and Linux traffic shaping at 1.5 Mbit/s. The branch seed was killed after 1 of 9 chunks. A replacement was observed **756 ms after Docker confirmed termination**. The returning seed reused 512 KiB locally, downloaded the remainder from its peer, and used zero additional origin bytes. All three SHA-256 digests matched. The [portable fault test](e2e/site_rollout_test.go) uses a throttled HTTP writer and kills a CLI seed during a blocked transfer.

Timings are observations on one workstation. The scale and fault tests run locally, independently of the six-agent hosted demo.

The [CLI end-to-end suite](e2e/rollout_test.go) checks actual staged files, authorization, pilot gating, persisted promotion, site separation, corrupt chunks, interrupted peer transfers, resume after process restart, and verified HTTPS. The [site rollout test](e2e/site_rollout_test.go) slows the origin stream and stops the seed during a rollout, then checks replacement, wave admission, and the origin cap. The [hosted demo suite](cmd/hosted-demo) covers visitor isolation, concurrent duplicate launches, repeat runs, expiry, cleanup, rate limits, and failure responses.

## Repository map

| Path | Purpose |
| --- | --- |
| [`cmd/wavedepot`](cmd/wavedepot) | Publisher, coordinator, agent, and operator CLI |
| [`internal/ferry`](internal/ferry) | Artifact verification, peer transfer, rollout policy, and embedded dashboard |
| [`e2e`](e2e) | Process-level tests and origin traffic benchmark |
| [`cmd/hosted-demo`](cmd/hosted-demo) | Render entry point and isolated public demo |

To run the hosted version locally, set `WAVEDEPOT_BIND_HOST=127.0.0.1` and supply a local test `WAVEDEPOT_ADMIN_TOKEN` of at least 32 characters. Run `go run ./cmd/hosted-demo` and open `http://127.0.0.1:10000/`. The hosted application provisions its synthetic fleet credentials internally.

## Deployment scope

Each coordinator serves one release. Pilot membership, promotion, and verified files persist on disk. Fleet check-ins, site-wave assignments, and transfer counters are rebuilt or reset after restart. If you intentionally remove a required pilot before promotion, publish a fresh release snapshot to establish a new roster.

The coordinator verifies the origin digest, and agents recheck staged artifacts before reporting readiness. File replacement or metadata changes trigger revalidation at the next check, and unchanged file metadata can reuse a digest result for up to 30 seconds. The installer is responsible for activation, rollback, and any platform-specific signature checks. Physical LAN deployment remains unverified.

The hosted service health check uses its dedicated operator fleet. Visitor status checks the individual run's origin and tracks whether each rollout phase finishes within its time limit. Visitor failures can be retried independently.

The dashboard layout draws on the [Tabler Vertical Dashboard demo](https://preview.tabler.io/layout-vertical.html).
