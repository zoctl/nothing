package diagnostic

import "time"

// BackupStatus describes the last reported drill. Neither consumer has to
// open an archive or take custody of the backup credentials.
type BackupStatus struct {
	Point    *BackupPoint `json:"point,omitempty"`
	Findings []string     `json:"findings"`
}

type BackupPoint struct {
	Index           uint64            `json:"index,string"`
	Started         time.Time         `json:"started"`
	Kept            int               `json:"kept"`
	AgeSeconds      float64           `json:"ageSeconds"`
	MaxAgeSeconds   float64           `json:"maxAgeSeconds"`
	DrillSeconds    float64           `json:"drillSeconds"`
	MaxDrillSeconds float64           `json:"maxDrillSeconds,omitempty"`
	Replacement     *ReplacementPoint `json:"replacement,omitempty"`
}

// The offline drill can run less often than the online backup.
type ReplacementPoint struct {
	Index           uint64    `json:"index,string"`
	Started         time.Time `json:"started"`
	AgeSeconds      float64   `json:"ageSeconds"`
	MaxAgeSeconds   float64   `json:"maxAgeSeconds"`
	DrillSeconds    float64   `json:"drillSeconds"`
	Voters          int       `json:"voters"`
	SecretsResealed int       `json:"secretsResealed"`
	SeedBootSeconds float64   `json:"seedBootSeconds,omitempty"`
}
