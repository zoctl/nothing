package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/server"
)

// LaunchSupervisor replaces the stable systemd entry point in place. In
// particular LISTEN_PID and the inherited listening sockets stay valid.
func LaunchSupervisor(dir, config string, notify bool) error {
	if err := slotEnvironment(dir); err != nil {
		return err
	}
	return execSlot(dir, config, notify)
}

func slotSocket(notify bool) (string, error) {
	if !notify {
		return "", nil
	}
	address := os.Getenv("NOTIFY_SOCKET")
	if len(address) < 2 || address[0] != '/' && address[0] != '@' {
		return "", errors.New("-slot-notify requires a systemd NOTIFY_SOCKET")
	}
	return address, nil
}

func slotReady(address string) error {
	if address == "" {
		return nil
	}
	c, err := net.DialUnix("unixgram", nil, &net.UnixAddr{Name: address, Net: "unixgram"})
	if err != nil {
		return err
	}
	defer c.Close()
	if err := c.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		return err
	}
	_, err = c.Write([]byte("READY=1"))
	return err
}

func execSlot(dir, config string, notify bool) error {
	address, err := slotSocket(notify)
	if err != nil {
		return err
	}
	path, trial, err := selectSlot(dir)
	if err != nil {
		return err
	}
	args := []string{path, "agent", "-part", "supervisor", "-config", config}
	if trial {
		args = append(args, "-trial", dir)
		if notify {
			// An older candidate must reject this flag rather than accept
			// itself without ever notifying the manager.
			args = append(args, "-slot-notify")
		}
	} else if notify {
		// The fallback may predate notification support. Only bound
		// startup of a new candidate, not ordinary workload recovery.
		if err := os.Unsetenv("NOTIFY_SOCKET"); err != nil {
			return err
		}
		if err := slotReady(address); err != nil {
			return err
		}
	}
	log.Printf("supervisor slot %s (trial=%t)", filepath.Base(path), trial)
	return syscall.Exec(path, args, os.Environ())
}

func slotEnvironment(dir string) error {
	if runtime.GOOS != "linux" || os.Getenv("NOTHING_UPGRADE_IDLE") != "" {
		return errors.New("supervisor slots require Linux without NOTHING_UPGRADE_IDLE")
	}
	return privateSlots(dir)
}

func privateSlots(dir string) error {
	fi, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || !fi.IsDir() || fi.Mode().Perm() != 0700 || !slotOwner(fi) {
		return errors.New("supervisor slots require an absolute private directory owned by the supervisor (0700)")
	}
	return nil
}

func slotOwner(fi os.FileInfo) bool {
	return fi.Sys().(*syscall.Stat_t).Uid == uint32(os.Geteuid())
}

// The unit is the only launcher. Consume next durably before trying to
// execute it, so even a bad executable or an early crash gets only one try.
func selectSlot(dir string) (string, bool, error) {
	current, err := slotImage(dir, "current")
	if err != nil {
		return "", false, err
	}
	if _, err := os.Lstat(filepath.Join(dir, "next")); errors.Is(err, os.ErrNotExist) {
		return current, false, nil
	} else if err != nil {
		return "", false, err
	}
	if err := moveSlot(dir, "next", "attempt"); err != nil {
		return "", false, err
	}
	candidate, err := slotImage(dir, "attempt")
	if err != nil {
		return "", false, err
	}
	return candidate, true, nil
}

func moveSlot(dir, from, to string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	if err := os.Rename(filepath.Join(dir, from), filepath.Join(dir, to)); err != nil {
		return err
	}
	return d.Sync()
}

func slotImage(dir, name string) (string, error) {
	marker := filepath.Join(dir, name)
	fi, err := os.Lstat(marker)
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() || !slotOwner(fi) || fi.Mode().Perm()&0022 != 0 || fi.Size() > 65 || fi.Sys().(*syscall.Stat_t).Nlink != 1 {
		return "", fmt.Errorf("unsafe supervisor slot %s", name)
	}
	data, err := os.ReadFile(marker)
	if err != nil {
		return "", err
	}
	digest := strings.TrimSuffix(string(data), "\n")
	if _, err := hex.DecodeString(digest); err != nil || len(digest) != 64 || strings.ToLower(digest) != digest {
		return "", fmt.Errorf("supervisor slot %s needs a lowercase SHA-256 digest", name)
	}
	path := filepath.Join(dir, digest)
	fi, err = os.Lstat(path)
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() || !slotOwner(fi) || fi.Mode().Perm() != 0500 || fi.Mode()&(os.ModeSetuid|os.ModeSetgid) != 0 {
		return "", fmt.Errorf("supervisor slot %s needs an owned executable (0500)", name)
	}
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	if hex.EncodeToString(h.Sum(nil)) != digest {
		return "", fmt.Errorf("supervisor slot %s digest mismatch", name)
	}
	return path, nil
}

// RunTrial is entered only by the candidate. A failed trial never rewrites
// current. The next systemd start ignores the leftover attempt marker.
func RunTrial(ctx context.Context, dir, config, version string, notify bool) error {
	address, err := slotSocket(notify)
	if err != nil {
		return err
	}
	if notify {
		// Keep the manager socket out of runtime probes and workloads.
		if err := os.Unsetenv("NOTIFY_SOCKET"); err != nil {
			return err
		}
	}
	if err := slotEnvironment(dir); err != nil {
		return err
	}
	c, err := Load(config)
	if err != nil {
		return err
	}
	if c.TLS == nil || c.TLS.Plain || server.IsWorkerToken(c.Token) || !c.RequireEmptyCgroup {
		return errors.New("supervisor trial requires cluster TLS without plain, a full node and requireEmptyCgroup")
	}
	if c.TrialSoak != "" {
		if !notify {
			return errors.New("trialSoak requires -slot-notify and a systemd startup timeout")
		}
		ctx = node.WithTrialSoak(ctx, duration(c.TrialSoak, 0))
	}
	return runPart(ctx, c, version, "supervisor", func(ctx context.Context) error {
		if err := acceptSlot(ctx, dir, runningBinary(), address); err != nil {
			return err
		}
		log.Printf("accepted supervisor slot %s", version)
		return nil
	})
}

func acceptSlot(ctx context.Context, dir string, self os.FileInfo, address string) error {
	path, err := slotImage(dir, "attempt")
	if err != nil {
		return err
	}
	fi, err := os.Stat(path)
	if err != nil || self == nil || !os.SameFile(fi, self) {
		return errors.New("supervisor trial executable changed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Do not replace the fallback if the manager can't be notified.
	if err := slotReady(address); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return moveSlot(dir, "attempt", "current")
}
