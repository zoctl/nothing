//go:build !linux

package agent

import (
	"context"
	"errors"
)

func RunRescue(context.Context, string, string, string, bool) error {
	return errors.New("rescue needs Linux")
}

func RunFallback(context.Context, string, string, string, string, bool) error {
	return errors.New("supervisor fallback needs Linux")
}
