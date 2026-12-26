package diagnostic

import "time"

// BackupStatus describes the last reported drill. Neither consumer has to
// open an archive or take custody of the backup credentials.
type BackupStatus struct {
	Point    *BackupPoint `json:"point,omitempty"`
	Findings []string     `json:"findings"`
}

type BackupPoint struct {
	Index           uint64    `json:"index,string"`
	Started         time.Time `json:"started"`
	Kept            int       `json:"kept"`
	AgeSeconds      float64   `json:"ageSeconds"`
	MaxAgeSeconds   float64   `json:"maxAgeSeconds"`
	DrillSeconds    float64   `json:"drillSeconds"`
	MaxDrillSeconds float64   `json:"maxDrillSeconds,omitempty"`
}
