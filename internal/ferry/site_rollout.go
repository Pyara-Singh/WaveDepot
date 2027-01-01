package ferry

import (
	"slices"
	"strings"
	"time"
)

// SitePolicy limits stable rollout waves and concurrent origin responses per site.
// A zero value for either field disables that limit.
type SitePolicy struct {
	WaveSize    int
	OriginLimit int
	SeedTimeout time.Duration
}

type SiteStatus struct {
	Site            string `json:"site"`
	Seed            string `json:"seed,omitempty"`
	SeedOnline      bool   `json:"seed_online"`
	SeedReady       bool   `json:"seed_ready"`
	Wave            int    `json:"wave"`
	WaveSize        int    `json:"wave_size"`
	Queued          int    `json:"queued"`
	OriginLimit     int    `json:"origin_limit"`
	OriginInFlight  int    `json:"origin_in_flight"`
	OriginPeak      int    `json:"origin_peak"`
	OriginThrottled int64  `json:"origin_throttled"`
	OriginBytes     int64  `json:"origin_bytes"`
}

const seedAdmission = -1

func (p SitePolicy) enabled() bool { return p.WaveSize > 0 || p.OriginLimit > 0 }

// Site state and admission decisions are protected by the coordinator mutex.
type siteRollout struct {
	seed      string
	standby   string
	wave      int
	inFlight  int
	peak      int
	throttled int64
	bytes     int64
}

func (c *Coordinator) staged(node session) bool {
	return node.report.ReleaseID == c.manifest.ID && node.report.State == "staged" &&
		len(node.report.Ready) == len(c.manifest.Chunks)
}

func (c *Coordinator) online(node session, now time.Time) bool {
	ttl := c.peerTTL
	if node.timeout > 0 {
		ttl = min(ttl, node.timeout)
	}
	return !node.seen.IsZero() && now.Sub(node.seen) <= ttl
}

// schedule runs under c.mu. Slots are a snapshot, never a reservation.
// Only a warming seed and one standby need a faster heartbeat. The seed
// must first acknowledge its assignment before we apply the shorter TTL.
func (c *Coordinator) schedule(report Report, assignment *Assignment) {
	site := c.sites[report.Site]
	if site == nil {
		return
	}
	if c.policy.OriginLimit > 0 {
		available := max(0, c.policy.OriginLimit-site.inFlight)
		assignment.OriginSlots = &available
	}
	timeout := min(c.policy.SeedTimeout, c.peerTTL)
	if timeout == 0 || site.seed == "" || c.staged(c.nodes[site.seed]) ||
		(report.ID != site.seed && report.ID != site.standby) {
		return
	}
	assignment.PollMillis = int(max(1, (timeout / 6).Milliseconds()))
	if report.ID == site.seed && report.ReleaseID == c.manifest.ID {
		node := c.nodes[report.ID]
		node.timeout = timeout
		c.nodes[report.ID] = node
	}
}

func (c *Coordinator) advanceSite(name string, now time.Time) {
	if c.policy.WaveSize == 0 || c.phase != "all" {
		return
	}
	site := c.sites[name]
	site.standby = ""
	seed := c.nodes[site.seed]
	elect := seed.report.Site != name || !c.online(seed, now)
	if elect {
		seed = session{}
	}
	var queued []string
	wavePending := false
	for id, node := range c.nodes {
		if node.report.Site != name {
			continue
		}
		if !c.online(node, now) {
			if !c.staged(node) && node.wave != 0 {
				node.wave = 0
				c.nodes[id] = node
			}
			continue
		}
		if elect && (seed.report.ID == "" || c.compareSeeds(node, seed) < 0) {
			seed = node
		}
		if node.report.Ring == "stable" && !c.staged(node) {
			if node.wave == 0 {
				queued = append(queued, id)
			} else if node.wave == site.wave {
				wavePending = true
			}
		}
	}
	if elect {
		site.seed = seed.report.ID
		if site.seed == "" {
			return
		}
		if seed.report.Ring == "stable" && seed.wave == 0 {
			seed.wave = seedAdmission
			c.nodes[site.seed] = seed
		}
	}
	if !c.staged(seed) {
		for _, id := range queued {
			if id != site.seed && (site.standby == "" || id < site.standby) {
				site.standby = id
			}
		}
		return
	}
	if wavePending || len(queued) == 0 {
		return
	}
	slices.Sort(queued)
	site.wave++
	for _, id := range queued[:min(c.policy.WaveSize, len(queued))] {
		node := c.nodes[id]
		node.wave = site.wave
		c.nodes[id] = node
	}
}

func (c *Coordinator) compareSeeds(a, b session) int {
	if c.staged(a) != c.staged(b) {
		if c.staged(a) {
			return -1
		}
		return 1
	}
	if difference := c.verifiedChunks(b) - c.verifiedChunks(a); difference != 0 {
		return difference
	}
	if a.report.Ring != b.report.Ring {
		if a.report.Ring == "pilot" {
			return -1
		}
		return 1
	}
	return strings.Compare(a.report.ID, b.report.ID)
}

func (c *Coordinator) verifiedChunks(node session) int {
	if node.report.ReleaseID == c.manifest.ID {
		return len(node.report.Ready)
	}
	return 0
}

func (c *Coordinator) siteStatuses(now time.Time) []SiteStatus {
	if len(c.sites) == 0 {
		return nil
	}
	queued := make(map[string]int, len(c.sites))
	for _, node := range c.nodes {
		if node.report.Ring == "stable" && c.online(node, now) && !c.eligible(node) {
			queued[node.report.Site]++
		}
	}
	var statuses []SiteStatus
	for name, site := range c.sites {
		seed := c.nodes[site.seed]
		online := seed.report.Site == name && c.online(seed, now)
		statuses = append(statuses, SiteStatus{
			Site: name, Seed: site.seed, SeedOnline: online, SeedReady: online && c.staged(seed),
			Wave: site.wave, WaveSize: c.policy.WaveSize, Queued: queued[name], OriginLimit: c.policy.OriginLimit,
			OriginInFlight: site.inFlight, OriginPeak: site.peak, OriginThrottled: site.throttled, OriginBytes: site.bytes,
		})
	}
	slices.SortFunc(statuses, func(a, b SiteStatus) int { return strings.Compare(a.Site, b.Site) })
	return statuses
}
