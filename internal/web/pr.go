package web

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// DraftFunc previews with an empty approval or submits the exact approved plan.
type DraftFunc func(ctx context.Context, commit, topic, approval string) (DraftResult, error)

type DraftResult struct {
	HeadSHA  string `json:"headSHA,omitempty"`
	Approval string `json:"approval,omitempty"`
	Number   int    `json:"number,omitempty"`
}

// One outstanding preview per console. The browser gets a single-use ticket,
// not a reusable CLI approval. Refreshing drift at a new commit drops it.
type prReview struct {
	commit, topic, ticket, approval string
	expires                         time.Time
}

func (p *prReview) handle(w http.ResponseWriter, r *http.Request, source *GitSource) {
	var in struct{ Commit, Topic, Ticket string }
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048))
	d.DisallowUnknownFields()
	if r.URL.RawQuery != "" || d.Decode(&in) != nil || d.Decode(new(any)) != io.EOF ||
		!spec.ValidGitBranch(in.Topic) || in.Topic == source.GitHub.Base {
		http.Error(w, "invalid draft request", 400)
		return
	}
	preview := r.PathValue("step") == "preview"
	if !preview && r.PathValue("step") != "submit" || preview != (in.Ticket == "") {
		http.Error(w, "expected a preview or approved submission", 400)
		return
	}
	if p.commit == "" || in.Commit != p.commit ||
		!preview && (in.Topic != p.topic || in.Ticket != p.ticket || !time.Now().Before(p.expires)) {
		http.Error(w, "refresh Git drift and preview the draft again", 409)
		return
	}
	approval := p.approval
	*p = prReview{commit: in.Commit}
	if preview {
		approval = ""
	}
	result, err := source.Draft(r.Context(), in.Commit, in.Topic, approval)
	if err != nil {
		if preview {
			http.Error(w, "Cannot preview. Check the pushed branch, GitHub access and the base commit, then refresh Git drift.", 502)
		} else {
			http.Error(w, "Cannot confirm this draft. Check GitHub before retrying, then refresh Git drift and review both tips.", 502)
		}
		return
	}
	if preview {
		p.topic, p.ticket, p.approval = in.Topic, rand.Text(), result.Approval
		p.expires = time.Now().Add(5 * time.Minute)
		respond(w, map[string]string{"headSHA": result.HeadSHA, "ticket": p.ticket}, nil)
		return
	}
	respond(w, map[string]int{"number": result.Number}, nil)
}
