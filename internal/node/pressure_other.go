//go:build !linux

package node

func pressurePercent(resource, dir string) (float64, bool) { return 0, false }
