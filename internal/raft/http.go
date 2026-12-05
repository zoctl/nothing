package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

// HTTPTransport sends the RPCs as JSON over HTTP to
// <Scheme>://<peer>/v1/raft/<rpc>; peers are host:port.
type HTTPTransport struct {
	Client *http.Client
	Scheme string // "http" or "https"
	Token  string // sent as a bearer token
}

func (t *HTTPTransport) call(ctx context.Context, peer, rpc string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.Scheme+"://"+peer+"/v1/raft/"+rpc, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if t.Token != "" {
		req.Header.Set("Authorization", "Bearer "+t.Token)
	}
	resp, err := t.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("raft %s to %s: %s: %s", rpc, peer, resp.Status, bytes.TrimSpace(msg))
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return err
	}
	// Read to the end, or the connection isn't used again and the next
	// call pays for a new one (and with TLS, a handshake).
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return nil
}

func (t *HTTPTransport) Vote(ctx context.Context, peer string, req *VoteRequest) (*VoteResponse, error) {
	var out VoteResponse
	return &out, t.call(ctx, peer, "vote", req, &out)
}

func (t *HTTPTransport) Append(ctx context.Context, peer string, req *AppendRequest) (*AppendResponse, error) {
	var out AppendResponse
	return &out, t.call(ctx, peer, "append", req, &out)
}

func (t *HTTPTransport) InstallSnapshot(ctx context.Context, peer string, req *SnapshotRequest) (*SnapshotResponse, error) {
	var out SnapshotResponse
	return &out, t.call(ctx, peer, "snapshot", req, &out)
}

// Register adds the three RPC endpoints to mux. Authentication is the
// caller's: wrap mux.
func (n *Node) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/raft/vote", func(w http.ResponseWriter, r *http.Request) {
		var req VoteRequest
		if decode(w, r, &req) {
			reply(w, n.HandleVote(&req))
		}
	})
	mux.HandleFunc("POST /v1/raft/append", func(w http.ResponseWriter, r *http.Request) {
		var req AppendRequest
		if decode(w, r, &req) {
			reply(w, n.HandleAppend(&req))
		}
	})
	mux.HandleFunc("POST /v1/raft/snapshot", func(w http.ResponseWriter, r *http.Request) {
		var req SnapshotRequest
		if !decode(w, r, &req) {
			return
		}
		resp, err := n.HandleSnapshot(&req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		reply(w, resp)
	})
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<30)).Decode(v); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func reply(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}
