package spec

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

var PressureConditions = []string{"cpuPressure", "memoryPressure", "ioPressure", "diskPressure"}

// PressureAvoid requires positive evidence for each condition. Reject null
// and empty lists instead of silently dropping a placement requirement.
type PressureAvoid []string

func (a *PressureAvoid) UnmarshalJSON(data []byte) error {
	var names []string
	if err := json.Unmarshal(data, &names); err != nil || len(names) == 0 {
		return errors.New("placement.avoid requires a nonempty list of pressure conditions")
	}
	for i, name := range names {
		if !slices.Contains(PressureConditions, name) || slices.Contains(names[:i], name) {
			return fmt.Errorf("placement.avoid: unknown or repeated condition %q", name)
		}
	}
	*a = names
	return nil
}
