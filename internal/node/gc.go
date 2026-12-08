package node

import (
	"context"
	"encoding/json"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// The agent's gc removes what runs here left and no longer use: images it
// pulled itself that no run has used for GCImages, and the files of
// instances that finished GCFiles ago, all but their logs, with the
// workspaces only finished ones name. Images it found there (imported by
// zgap, say, on a node with no registry to pull from) are never its to
// remove.

// imageRemover is a runtime whose images gc can remove.
type imageRemover interface {
	RemoveImage(ctx context.Context, image string) error
}

// imageKey names an image on a runtime: "containerd docker.io/library/nginx:latest".
func imageKey(rt Runtime, image string) string {
	return rt.Name() + " " + NormalizeImage(image)
}

// imagesFile keeps the images the agent pulled and when a run last let go
// of each, across restarts.
func (a *Agent) imagesFile() string { return filepath.Join(a.cfg.DataDir, "images.json") }

func (a *Agent) loadImages() {
	a.imgSeen = map[string]time.Time{}
	if b, err := os.ReadFile(a.imagesFile()); err == nil {
		json.Unmarshal(b, &a.imgSeen)
	}
}

// saveImages writes the record; imgMu is held.
func (a *Agent) saveImages() {
	b, _ := json.Marshal(a.imgSeen)
	tmp := a.imagesFile() + ".tmp"
	err := os.WriteFile(tmp, b, 0o600)
	if err == nil {
		err = os.Rename(tmp, a.imagesFile())
	}
	if err != nil {
		a.cfg.Logf("gc: %v", err)
	}
}

// holdImage keeps gc off an image while a run of it is about.
func (a *Agent) holdImage(key string) {
	a.imgMu.Lock()
	a.imgUse[key]++
	a.imgMu.Unlock()
}

// usedImage is an image a run has, pulled just now or there already. One
// it pulled becomes the agent's to remove.
func (a *Agent) usedImage(key string, pulled bool) {
	a.imgMu.Lock()
	defer a.imgMu.Unlock()
	if _, ok := a.imgSeen[key]; ok || pulled {
		a.imgSeen[key] = time.Now().UTC()
		a.saveImages()
	}
}

// letGoImage is a run that held the image ending.
func (a *Agent) letGoImage(key string) {
	a.imgMu.Lock()
	defer a.imgMu.Unlock()
	if a.imgUse[key]--; a.imgUse[key] <= 0 {
		delete(a.imgUse, key)
	}
	if _, ok := a.imgSeen[key]; ok {
		a.imgSeen[key] = time.Now().UTC()
		a.saveImages()
	}
}

// finished is an instance here that won't run again: it succeeded, failed
// or was stopped (a lost one may come back).
type finished struct {
	uid       uint64
	at        time.Time
	workspace string
}

// GCOptions are the ages a gc pass removes from; a negative one skips
// that part.
type GCOptions struct {
	Images time.Duration // since a run last used an image this agent pulled
	Files  time.Duration // since an instance finished
	Dry    bool          // only say what would go
}

// GCReport is what a gc pass removed, or would.
type GCReport struct {
	Images     []string `json:"images,omitempty"`     // "runtime image"
	Instances  []string `json:"instances,omitempty"`  // finished instances whose files went, logs kept
	Workspaces []string `json:"workspaces,omitempty"` // of runs whose jobs all finished
	Bytes      int64    `json:"bytes"`                // what the files took
	Errors     []string `json:"errors,omitempty"`
	Dry        bool     `json:"dry,omitempty"`
}

func (r GCReport) empty() bool {
	return len(r.Images)+len(r.Instances)+len(r.Workspaces)+len(r.Errors) == 0
}

// GC removes what's older than o says, now.
func (a *Agent) GC(ctx context.Context, o GCOptions) GCReport {
	rep := GCReport{Dry: o.Dry}
	if o.Files >= 0 {
		a.gcFiles(o, &rep)
	}
	if o.Images >= 0 {
		a.gcImages(ctx, o, &rep)
	}
	return rep
}

// keptFiles stay in a finished instance's directory: its logs, and its
// UID, which says whose they are.
var keptFiles = map[string]bool{".logs": true, ".uid": true}

// gcFiles holds the lock throughout, as the sweep in sync does: no runner
// starts in a directory while it's being emptied.
func (a *Agent) gcFiles(o GCOptions, rep *GCReport) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.mine == nil {
		return // no sync yet: what's here is unknown
	}
	now := time.Now()
	old := func(f finished) bool { return !f.at.IsZero() && now.Sub(f.at) >= o.Files }
	young := map[string]bool{} // workspaces a finished instance named too recently
	named := map[string]bool{}
	for _, name := range slices.Sorted(maps.Keys(a.finished)) {
		f := a.finished[name]
		if f.workspace != "" {
			named[f.workspace] = true
			if !old(f) {
				young[f.workspace] = true
			}
		}
		if !old(f) {
			continue
		}
		if r := a.runners[name]; r != nil && (r.uid != f.uid || !closed(r.done)) {
			continue
		}
		dir := filepath.Join(a.cfg.DataDir, "instances", name)
		if b, _ := os.ReadFile(filepath.Join(dir, ".uid")); strings.TrimSpace(string(b)) != strconv.FormatUint(f.uid, 10) {
			continue
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		gone := false
		for _, e := range entries {
			if keptFiles[e.Name()] {
				continue
			}
			p := filepath.Join(dir, e.Name())
			n := dirSize(p)
			if !o.Dry {
				if err := os.RemoveAll(p); err != nil {
					rep.Errors = append(rep.Errors, err.Error())
					continue
				}
			}
			rep.Bytes += n
			gone = true
		}
		if gone {
			rep.Instances = append(rep.Instances, name)
		}
	}
	for _, ws := range slices.Sorted(maps.Keys(named)) {
		if young[ws] || a.wsBusy[ws] {
			continue
		}
		p := filepath.Join(a.cfg.DataDir, "workspaces", ws)
		if _, err := os.Lstat(p); err != nil {
			continue
		}
		n := dirSize(p)
		if !o.Dry {
			if err := os.RemoveAll(p); err != nil {
				rep.Errors = append(rep.Errors, err.Error())
				continue
			}
		}
		rep.Bytes += n
		rep.Workspaces = append(rep.Workspaces, ws)
	}
}

// gcImages holds imgMu throughout: a run that wants an image waits for its
// removal, then pulls it again.
func (a *Agent) gcImages(ctx context.Context, o GCOptions, rep *GCReport) {
	a.imgMu.Lock()
	defer a.imgMu.Unlock()
	now := time.Now()
	changed := false
	for _, key := range slices.Sorted(maps.Keys(a.imgSeen)) {
		if a.imgUse[key] > 0 || now.Sub(a.imgSeen[key]) < o.Images {
			continue
		}
		name, ref, _ := strings.Cut(key, " ")
		a.rtMu.RLock()
		rm, ok := a.rts[name].(imageRemover)
		a.rtMu.RUnlock()
		if !ok {
			continue // its runtime isn't here (yet)
		}
		if !o.Dry {
			if err := rm.RemoveImage(ctx, ref); err != nil {
				rep.Errors = append(rep.Errors, err.Error())
				continue
			}
			delete(a.imgSeen, key)
			changed = true
		}
		rep.Images = append(rep.Images, key)
	}
	if changed {
		a.saveImages()
	}
}

func closed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// dirSize is what the regular files under p take.
func dirSize(p string) int64 {
	var n int64
	filepath.WalkDir(p, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			if info, err := d.Info(); err == nil {
				n += info.Size()
			}
		}
		return nil
	})
	return n
}

// gcLoop runs a pass every GCEvery until ctx ends.
func (a *Agent) gcLoop(ctx context.Context) {
	if a.cfg.GCEvery < 0 {
		return
	}
	t := time.NewTicker(a.cfg.GCEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		a.logGC(a.GC(ctx, GCOptions{Images: a.cfg.GCImages, Files: a.cfg.GCFiles}))
	}
}

func (a *Agent) logGC(rep GCReport) {
	if rep.empty() {
		return
	}
	a.cfg.Logf("gc: %d images, files of %d instances and %d workspaces (%d MiB)%s",
		len(rep.Images), len(rep.Instances), len(rep.Workspaces), rep.Bytes>>20, map[bool]string{true: ", errors: " + strings.Join(rep.Errors, "; ")}[len(rep.Errors) > 0])
}

// gcNow is POST /v1/agent/gc: a pass now with the agent's ages, or
// older's for both; dry=1 only says what would go.
func (a *Agent) gcNow(w http.ResponseWriter, r *http.Request) {
	o := GCOptions{Images: a.cfg.GCImages, Files: a.cfg.GCFiles, Dry: r.URL.Query().Get("dry") != ""}
	if s := r.URL.Query().Get("older"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil || d < 0 {
			http.Error(w, `{"error":"older: a duration like 24h"}`, http.StatusBadRequest)
			return
		}
		o.Images, o.Files = d, d
	}
	rep := a.GC(r.Context(), o)
	if !o.Dry {
		a.logGC(rep)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(rep)
}
