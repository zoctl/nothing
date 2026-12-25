package main

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/raft"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

const snapshotUsage = `usage:
  nothing snapshot save -key-file KEY -in PATH/raft/snapshot.json -out FILE
  nothing snapshot save -online -key-file KEY -out FILE
  nothing snapshot verify -key-file KEY -in FILE
  nothing snapshot restore -key-file KEY -in FILE -isolated -dir NEW_DIR
  nothing snapshot drill -key-file KEY -in FILE -isolated
  nothing snapshot recover -key-file KEY -in FILE -isolated -dir NEW_DIR
      -old-token-file OLD -new-token-file NEW [-omit-pools]
      -peer IP:PORT (repeat for 3 or 5 voters)
KEY is a private file of 32 random bytes, not the cluster token.
Offline save reads only the compacted checkpoint. Online save needs HTTPS and the cluster token.
Restore exports plaintext store data, not a server.`

// v1: authenticated header, random nonce, encrypted Raft snapshot.json and tag.
const snapshotHeader = "nothing snapshot v1\n"
const maxCheckpoint = raft.MaxCheckpoint

func snapshotCmd(ctx context.Context, out io.Writer, args []string) error {
	return snapshotWithClient(ctx, out, args, snapshotClient)
}

func snapshotWithClient(ctx context.Context, out io.Writer, args []string, client func() (*api.Client, error)) error {
	if len(args) == 0 {
		return errors.New(snapshotUsage)
	}
	op := args[0]
	fs := flag.NewFlagSet("snapshot", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	key := fs.String("key-file", "", "")
	in := fs.String("in", "", "")
	var dest string
	var isolated, online bool
	var recovery recoveryOptions
	switch op {
	case "save":
		fs.StringVar(&dest, "out", "", "")
		fs.BoolVar(&online, "online", false, "")
	case "verify":
	case "drill":
		fs.BoolVar(&isolated, "isolated", false, "")
	case "recover":
		fs.StringVar(&recovery.oldFile, "old-token-file", "", "")
		fs.StringVar(&recovery.newFile, "new-token-file", "", "")
		fs.BoolVar(&recovery.omitPools, "omit-pools", false, "")
		fs.Var(&recovery.peers, "peer", "")
		fallthrough
	case "restore":
		fs.StringVar(&dest, "dir", "", "")
		fs.BoolVar(&isolated, "isolated", false, "")
	default:
		return errors.New(snapshotUsage)
	}
	if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || *key == "" || online == (*in != "") ||
		(op != "verify" && op != "drill" && dest == "") || (op != "save" && op != "verify" && !isolated) {
		return errors.New(snapshotUsage)
	}

	aead, err := snapshotCipher(*key)
	if err != nil {
		return err
	}
	limit := maxCheckpoint
	if op != "save" {
		limit += len(snapshotHeader) + aead.Overhead()
	}
	var raw []byte
	if online {
		if err := ctx.Err(); err != nil {
			return err
		}
		c, clientErr := client()
		if clientErr != nil {
			return clientErr
		}
		raw, err = onlineSnapshot(ctx, c)
	} else {
		// Offline saves and restores still finish once started.
		if op != "drill" && op != "recover" {
			ctx = context.WithoutCancel(ctx)
		}
		raw, err = readSnapshotFile(*in, limit, false)
	}
	if err != nil {
		return err
	}
	header := []byte(snapshotHeader)
	if op != "save" {
		body, ok := bytes.CutPrefix(raw, header)
		if !ok {
			return errors.New("not a v1 encrypted snapshot")
		}
		raw, err = aead.Open(body[:0], nil, body, header)
		if err != nil {
			return errors.New("snapshot authentication failed: wrong key or damaged file")
		}
	}
	index, data, err := raft.DecodeCheckpoint(raw)
	if err != nil {
		return err
	}
	if !validSnapshotStore(index, data) {
		return errors.New("invalid or incompatible store snapshot")
	}

	var result string
	switch op {
	case "save":
		if err := ctx.Err(); err != nil {
			return err
		}
		archive := aead.Seal([]byte(snapshotHeader), nil, raw, header)
		if err := publishSnapshot(ctx, dest, archive); err != nil {
			return err
		}
		result = "saved compacted snapshot (log excluded)"
		if online {
			result = "saved online snapshot"
		}
	case "verify":
		result = "verified snapshot"
	case "drill", "recover":
		return recovery.run(ctx, out, dest, index, data)
	case "restore":
		// No snapshot.json, peer configuration or hard state. An agent
		// can't mistake the export for a Raft data directory.
		if err := os.Mkdir(dest, 0o700); err != nil {
			return err
		}
		if err := publishSnapshot(ctx, dest+string(os.PathSeparator)+"store-export.json", data); err != nil {
			return err
		}
		result = "restored isolated plaintext store export (not bootable)"
	}
	_, err = fmt.Fprintf(out, "%s at Raft index %d\n", result, index)
	return err
}

// No-ops and membership entries advance Raft without a store write. Check
// revisions against the store index, not just the enclosing Raft index.
func validSnapshotStore(index uint64, data []byte) bool {
	// Restore assumes non-nil object and KV pointers on disk. Check them
	// before handing an offline file to it.
	var meta struct {
		Index   uint64            `json:"index"`
		Kinds   map[string]uint64 `json:"kind_index"`
		Objects []*spec.Meta      `json:"objects"`
		KV      []*store.KV       `json:"kv"`
	}
	if json.Unmarshal(data, &meta) != nil || meta.Index > index || meta.Kinds == nil {
		return false
	}
	for kind, rev := range meta.Kinds {
		if kind == "" || rev == 0 || rev > meta.Index {
			return false
		}
	}
	for _, o := range meta.Objects {
		if o == nil || o.Name == "" || o.UID == 0 || o.UID > o.Version || o.Version > meta.Kinds[o.Kind] {
			return false
		}
	}
	for _, kv := range meta.KV {
		if kv == nil || len(kv.Key) == 0 || kv.Create == 0 || kv.Create > kv.Mod || kv.Mod > meta.Index || kv.Version <= 0 {
			return false
		}
	}
	s := store.New()
	if s.Restore(data) != nil {
		return false
	}
	for _, l := range s.Leases() {
		if l.ID <= 0 || l.TTL <= 0 {
			return false
		}
	}
	for _, kv := range meta.KV {
		if kv.Lease != 0 && s.Lease(kv.Lease) == nil {
			return false
		}
	}
	// The writer is deterministic. Reject duplicates or newer fields this
	// build would silently drop rather than exporting a partial recovery.
	roundTrip, err := s.Snapshot()
	return err == nil && bytes.Equal(roundTrip, data)
}

func snapshotCipher(path string) (cipher.AEAD, error) {
	key, err := readSnapshotFile(path, 32, true)
	if err != nil || len(key) != 32 || bytes.Count(key, key[:1]) == len(key) {
		return nil, errors.New("snapshot key must be a private regular file with 32 random bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func readSnapshotFile(path string, limit int, private bool) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("expected a regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !os.SameFile(info, st) || (private && st.Mode().Perm()&0o077 != 0) {
		return nil, errors.New("unsafe snapshot input")
	}
	if st.Size() <= 0 {
		return nil, errors.New("empty snapshot input")
	}
	if st.Size() > int64(limit) {
		return nil, errors.New("snapshot input too large")
	}
	// Ask for one extra byte to reject growth as well as truncation.
	b := make([]byte, st.Size()+1)
	n, err := io.ReadFull(f, b)
	if n != int(st.Size()) || err != io.ErrUnexpectedEOF {
		return nil, errors.New("could not read a stable snapshot input")
	}
	return b[:n], nil
}

// Link, not rename: the destination must still be absent when we publish.
func publishSnapshot(ctx context.Context, path string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Don't clean a path containing symlinks and .. after making the directory.
	dir, _ := filepath.Split(path)
	if dir == "" {
		dir = "."
	}
	f, err := os.CreateTemp(dir, ".snapshot-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Link(f.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
