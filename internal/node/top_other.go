//go:build !linux && !darwin

package node

// host and processes know only Linux and macOS.
func host(*Usage) {}

func processes() ([]proc, float64) { return nil, 0 }
