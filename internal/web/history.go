package web

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Only fixed, bounded queries. The metrics client never carries cluster credentials.
var expressions = map[string]string{
	"CPU":         `100*(1-avg by(instance)(rate(node_cpu_seconds_total{job="node",mode="idle"}[3m])))`,
	"Memory":      `100*(1-node_memory_MemAvailable_bytes{job="node"}/node_memory_MemTotal_bytes{job="node"})`,
	"Disk":        `100*(1-node_filesystem_avail_bytes{job="node",fstype=~"ext4|xfs|btrfs|apfs|zfs"}/node_filesystem_size_bytes{job="node"})`,
	"Receive":     `sum by(instance)(rate(node_network_receive_bytes_total{job="node",device!~"lo|veth.*"}[3m]))`,
	"Send":        `sum by(instance)(rate(node_network_transmit_bytes_total{job="node",device!~"lo|veth.*"}[3m]))`,
	"Load":        `node_load5{job="node"}`,
	"Temperature": `max by(instance)(node_thermal_zone_temp{job="node"})`,
	"Read":        `sum by(instance)(rate(node_disk_read_bytes_total{job="node"}[3m]))`,
	"Write":       `sum by(instance)(rate(node_disk_written_bytes_total{job="node"}[3m]))`,
}

// PSI "some" counts wall time with at least one task stalled, not total
// task-seconds. Keep the lookback at least as long as the sample spacing.
func pressureQueries(window int64) map[string]string {
	queries := make(map[string]string)
	for _, resource := range []string{"cpu", "memory", "io"} {
		queries[resource] = `100*rate(node_pressure_` + resource + `_waiting_seconds_total{job="node"}[` + strconv.FormatInt(window, 10) + `s])`
	}
	return queries
}

func history(base string) http.HandlerFunc {
	return metricsHandler(base, &http.Client{Timeout: 8 * time.Second, CheckRedirect: noRedirect})
}

func metricsHandler(base string, client *http.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		hours, view := params.Get("hours"), params.Get("group")
		if base == "" || (hours != "1" && hours != "6" && hours != "24") {
			http.NotFound(w, r)
			return
		}
		h, _ := strconv.Atoi(hours)
		end := time.Now().Unix()
		step := int64(h * 30)
		end -= end % step
		queries := expressions
		window := max(180, step)
		switch view {
		case "":
		case "pressure":
			queries = pressureQueries(window)
		default:
			http.NotFound(w, r)
			return
		}
		out := map[string]json.RawMessage{}
		var group sync.WaitGroup
		var mu sync.Mutex
		for key, expr := range queries {
			group.Go(func() {
				q := url.Values{"query": {expr}, "start": {strconv.FormatInt(end-120*step, 10)}, "end": {strconv.FormatInt(end, 10)}, "step": {strconv.FormatInt(step, 10)}}
				req, err := http.NewRequestWithContext(r.Context(), "GET", strings.TrimRight(base, "/")+"/api/v1/query_range?"+q.Encode(), nil)
				if err != nil {
					return
				}
				res, err := client.Do(req)
				if err != nil {
					return
				}
				defer res.Body.Close()
				var reply struct {
					Status string
					Data   struct{ Result json.RawMessage }
				}
				if res.StatusCode == 200 && json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&reply) == nil && reply.Status == "success" && len(reply.Data.Result) > 0 {
					mu.Lock()
					out[key] = reply.Data.Result
					mu.Unlock()
				}
			})
		}
		group.Wait()
		if len(out) == 0 {
			respond(w, nil, errors.New("metrics unavailable"))
			return
		}
		if view == "pressure" {
			// Keep gaps at either end visible even when no series spans the range.
			respond(w, map[string]any{"end": end, "step": step, "window": window, "series": out}, nil)
			return
		}
		w.Header().Set("X-Nothing-History-End", strconv.FormatInt(end, 10))
		respond(w, out, nil)
	}
}
