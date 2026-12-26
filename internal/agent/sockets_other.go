//go:build !linux

package agent

import "errors"

func checkSocketRange(int) error {
	return errors.New("supervisor socket activation requires Linux")
}
