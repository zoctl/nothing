//go:build !linux

package agent

import (
	"context"
	"errors"
)

func RunRescue(context.Context, string, string, string, bool) error {
	return errors.New("rescue needs Linux")
}
