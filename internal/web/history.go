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

func history(base string) http.HandlerFunc {
	return metricsHandler(base, &http.Client{Timeout: 8 * time.Second, CheckRedirect: noRedirect})
}

func metricsHandler(base string, client *http.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		hours := r.URL.Query().Get("hours")
		if base == "" || (hours != "1" && hours != "6" && hours != "24") {
			http.NotFound(w, r)
			return
		}
		h, _ := strconv.Atoi(hours)
		end := time.Now().Unix()
		step := int64(h * 30)
		end -= end % step
		out := map[string]json.RawMessage{}
		var group sync.WaitGroup
		var mu sync.Mutex
		for key, expr := range expressions {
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
		respond(w, out, nil)
	}
}
