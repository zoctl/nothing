//go:build !linux && !darwin

package node

// host and processes know only Linux and macOS.
func host(*Usage)        {}
func hostMemory() uint64 { return 0 }

func processes() ([]proc, float64) { return nil, 0 }
