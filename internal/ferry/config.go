package ferry

import "os"

const (
	originAgentHeader       = "X-WaveDepot-Agent"
	legacyOriginAgentHeader = "X-PatchFerry-Agent"
)

// ConfigEnv reads a WaveDepot setting, falling back to the previous environment prefix.
func ConfigEnv(name string) string {
	if value, exists := os.LookupEnv("WAVEDEPOT_" + name); exists {
		return value
	}
	return os.Getenv("PATCHFERRY_" + name)
}
