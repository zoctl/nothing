package web

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func TestPressureHistory(t *testing.T) {
	for _, hours := range []int{1, 6, 24} {
		step := hours * 30
		window := max(step, 180)
		var mu sync.Mutex
		seen := map[string]int{}
		var start, end string
		client := &http.Client{Transport: fake(func(r *http.Request) *http.Response {
			q := r.URL.Query()
			if r.Method != "GET" || r.URL.Path != "/metrics/api/v1/query_range" || r.Header.Get("Authorization") != "" || len(q) != 4 || q.Get("step") != strconv.Itoa(step) {
				t.Error("unexpected metrics request")
			}
			mu.Lock()
			defer mu.Unlock()
			if end == "" {
				start, end = q.Get("start"), q.Get("end")
			} else if q.Get("start") != start || q.Get("end") != end {
				t.Error("unaligned series")
			}
			expr := q.Get("query")
			seen[expr]++
			if strings.Contains(expr, "_memory_") {
				return answer(503, "offline")
			}
			return answer(200, `{"status":"success","data":{"result":[]}}`)
		})}
		h := metricsHandler("https://example.com/metrics/", client)
		w := get(h, "/history?group=pressure&hours="+strconv.Itoa(hours)+"&query=arbitrary")
		var got struct {
			End, Step, Window int
			Series            map[string]json.RawMessage
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.Step != step || got.Window != window || got.End <= 0 || got.End%step != 0 || strconv.Itoa(got.End) != end || strconv.Itoa(got.End-hours*3600) != start {
			t.Fatal("wrong range", hours, w.Body)
		}
		if len(got.Series) != 2 || string(got.Series["cpu"]) != "[]" || string(got.Series["io"]) != "[]" || len(seen) != 3 {
			t.Fatal("wrong partial response", seen, got.Series)
		}
		for _, key := range []string{"cpu", "memory", "io"} {
			if seen[`100*rate(node_pressure_`+key+`_waiting_seconds_total{job="node"}[`+strconv.Itoa(window)+`s])`] != 1 {
				t.Fatal("unexpected queries", seen)
			}
		}
	}
}

func TestPressureHistoryLimits(t *testing.T) {
	client := &http.Client{Transport: fake(func(r *http.Request) *http.Response {
		if strings.Contains(r.URL.Query().Get("query"), "node_pressure_") {
			t.Error("unexpected pressure query")
		}
		return answer(200, `{"status":"success","data":{"result":[]}}`)
	})}
	h := metricsHandler("https://example.com", client)
	if get(h, "/history?hours=1").Code != 200 || get(h, "/history?hours=1&group=other").Code != 404 || get(h, "/history?hours=2&group=pressure").Code != 404 || get(metricsHandler("", client), "/history?hours=1&group=pressure").Code != 404 {
		t.Fatal("unexpected history mode")
	}
}

func TestPressureView(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const host = {kind:"Node", name:"n1", spec:{}, status:{ready:true}};
objects.set(ref(host), host);
const location = {hash:"#Node/n1"};
assert.doesNotMatch(detail(host), /Pressure history/);
state.history = true;
assert.match(detail(host), /Pressure history/);
const cpu = {metric:{instance:"n1:9100"}, values:[[3600,"0"],[3630,"NaN"],[3660,"2.31"],[3675,"50"],[7200,"+Inf"],[7230,"80"]]};
const wrong = instance => ({metric:{instance}, values:[[7200,"99"]]});
const data = {end:7200, step:30, window:180, series:{cpu:[cpu,wrong("n10"),wrong("n1:other")],io:[]}};
const body = pressureView("n1",data);
assert.match(body,/3 minutes.*CPU.*At end n\/a.*rect x="0".*rect x="6".*Peak 2\.31%.*2\/121 samples.*Memory: Query failed.*I\/O: No series/);
assert.doesNotMatch(body,/NaN|Infinity|99\.00%/);
data.series.cpu.push(wrong("n1"));
data.series.io = [{metric:{instance:"n1"},values:[[7200,"0"]]}];
data.series.memory = [{metric:{instance:"n1"},values:[[7200,"NaN"]]}];
assert.match(pressureView("n1",data),/CPU: Multiple exporter series.*Memory: No samples.*I\/O.*At end 0\.00%.*rect x="360"/);
hours = 24;
showReport = (title,path,render) => [title,path,render(data)];
action("pressure").then(([title,path,body]) => {
  assert.match(title,/Node\/n1.*24h/);
  assert.equal(path,"history?group=pressure&hours=24");
  assert.match(body,/CPU: Multiple exporter series/);
});
`)
}
