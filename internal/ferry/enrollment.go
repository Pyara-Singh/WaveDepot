package ferry

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Device binds one independently provisioned credential to an agent identity.
type Device struct {
	ID    string `json:"id"`
	Site  string `json:"site"`
	Ring  string `json:"ring"`
	Token string `json:"token"`
}

func LoadDevices(path string) ([]Device, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var devices []Device
	if err := decodeJSON(file, &devices, maxReportJSON); err != nil {
		return nil, errors.New("invalid device enrollment file")
	}
	return devices, nil
}

func enrollment(devices []Device, admin string) (map[string]Device, error) {
	if len(devices) == 0 || len(devices) > maxAgents {
		return nil, fmt.Errorf("enroll between 1 and %d devices", maxAgents)
	}
	byID := make(map[string]Device, len(devices))
	tokens := map[string]bool{admin: true}
	for _, device := range devices {
		if !portableName.MatchString(device.ID) || !portableName.MatchString(device.Site) ||
			(device.Ring != "pilot" && device.Ring != "stable") ||
			len(device.Token) < 32 || len(device.Token) > 256 || strings.ContainsAny(device.Token, " \t\r\n") ||
			tokens[device.Token] || byID[device.ID].ID != "" {
			return nil, errors.New("each device needs a unique ID, valid site and ring, and a distinct token of at least 32 characters")
		}
		byID[device.ID], tokens[device.Token] = device, true
	}
	return byID, nil
}

func (c *Coordinator) authenticateDevice(w http.ResponseWriter, r *http.Request, id string) (Device, bool) {
	device, enrolled := c.devices[id]
	actual, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !enrolled || !bearer || subtle.ConstantTimeCompare([]byte(device.Token), []byte(actual)) != 1 {
		http.Error(w, "valid device credentials required", http.StatusUnauthorized)
		return Device{}, false
	}
	return device, true
}

type pilotRoster struct {
	Release string   `json:"release"`
	IDs     []string `json:"ids"`
}

func persistPilots(dir, release string, devices map[string]Device, required []string) (map[string]struct{}, error) {
	for _, id := range required {
		if devices[id].Ring != "pilot" {
			return nil, fmt.Errorf("required pilot %q must be enrolled as a pilot", id)
		}
	}
	path := filepath.Join(dir, "pilots.json")
	var previous pilotRoster
	file, err := os.Open(path)
	if err == nil {
		err = decodeJSON(file, &previous, maxReportJSON)
		_ = file.Close()
		if err != nil || previous.Release != release || len(previous.IDs) > maxAgents {
			return nil, errors.New("invalid persisted pilot roster")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	pilots := make(map[string]struct{})
	for _, id := range previous.IDs {
		if !portableName.MatchString(id) {
			return nil, errors.New("invalid persisted pilot ID")
		}
		pilots[id] = struct{}{}
	}
	for id, device := range devices {
		if device.Ring == "pilot" {
			pilots[id] = struct{}{}
		}
	}
	if len(pilots) > maxAgents {
		return nil, errors.New("persisted pilot roster exceeds fleet capacity")
	}
	ids := make([]string, 0, len(pilots))
	for id := range pilots {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	if previous.Release != release || !slices.Equal(ids, previous.IDs) {
		if err := writeAtomic(path, func(file *os.File) error {
			return json.NewEncoder(file).Encode(pilotRoster{Release: release, IDs: ids})
		}); err != nil {
			return nil, fmt.Errorf("persist pilot roster: %w", err)
		}
	}
	return pilots, nil
}
