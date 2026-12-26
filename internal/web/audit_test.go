package web

import (
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
)

func TestAuditReport(t *testing.T) {
	const page = `{"index":9007199254740995,"unavailableThrough":9007199254740993,"records":[
		{"index":9007199254740994,"actor":"admin","action":"put","object":"Secret/db","uid":9007199254740993,"generation":2,"extra":"private"},
		{"index":9007199254740995,"actor":"raft","action":"leaderElected","object":"Raft/cluster","term":3,"memberID":"9007199254740997"}]}`
	body := page
	reads := 0
	client := &api.Client{Token: "dummy", Addrs: []string{"https://one.example.com"}, HTTP: &http.Client{Transport: fake(func(r *http.Request) *http.Response {
		if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer dummy" {
			t.Error("unexpected method or credential")
		}
		if r.URL.RequestURI() != "/v1/audit" {
			return answer(200, `[]`)
		}
		reads++
		if body == "" {
			return answer(409, `{"error":"private"}`)
		}
		res := answer(200, body)
		res.Header.Set("X-Nothing-Index", "9007199254740995")
		return res
	})}}
	off := handler(client, origin, Sources{})
	if get(off, "/audit").Code != 404 || reads != 0 {
		t.Fatal("audit available by default")
	}
	h := handler(client, origin, Sources{Audit: true})
	if state := get(h, "/state").Body.String(); !strings.Contains(state, `"audit":true`) || reads != 0 {
		t.Fatal("report should not run on refresh")
	}
	w := get(h, "/audit?since=1&reveal=1")
	got := w.Body.String()
	if reads != 1 || w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" || strings.Contains(got, "private") {
		t.Fatal("unexpected audit response")
	}
	for _, want := range []string{`"index":"9007199254740995"`, `"unavailableThrough":"9007199254740993"`, `"uid":"9007199254740993"`, `"actor":"admin"`, `"memberID":"9007199254740997"`} {
		if !strings.Contains(got, want) {
			t.Error("missing", want)
		}
	}
	for _, body = range []string{"", `{"index":2,"records":[]}`, strings.Replace(page, "admin", "private", 1), strings.Replace(page, "9007199254740994", "9007199254740996", 1)} {
		if w := get(h, "/audit"); w.Code != 502 || strings.Contains(w.Body.String(), "private") {
			t.Fatal("did not suppress unusable history")
		}
	}
}

func TestAuditView(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const svc = {kind:"Service", name:"web", spec:{}};
objects.set(ref(svc), svc);
assert.doesNotMatch(overview()+detail(svc),/Mutation audit/);
state.audit = true;
assert.match(overview()+detail(svc),/Mutation audit[\s\S]*Mutation audit/);
assert.match(auditView({index:"41",unavailableThrough:"35"}),/Index 41.*incomplete through index 35/);
assert.doesNotMatch(auditView({index:"41",unavailableThrough:"0"}),/incomplete/);
assert.match(auditRow({actor:"<actor>",action:"<action>",object:"Service/web",uid:"9007199254740993",generation:"2"}),/href="#Service\/web".*&#60;actor&#62;.*&#60;action&#62;.*UID 9007199254740993 · g2/);
assert.match(auditRow({term:"3",memberID:"9007199254740995"}),/Term 3 · Member 9007199254740995/);
assert.match(auditRow({changes:"12"}),/Changes 12/);
{
const input = {value:""}, count = {}, more = {}, rows = {replaceChildren(){this.items=""},insertAdjacentHTML(_,html){this.items+=html}};
document.querySelector = s => ({"#audit-filter":input,"#audit-count":count,"#audit-more":more,"#audit-rows":rows})[s];
const records = Array.from({length:101},(_,i)=>({object:ref(svc),actor:i?"admin":"worker/a",action:"put",index:String(i+1)}));
records.push({object:"Secret/db",actor:"admin",action:"create"});
filterAudit(records,ref(svc));
assert.match(count.textContent,/100 of 101/);
assert.match(rows.items,/Index 101.*Index 2</);
assert.doesNotMatch(rows.items,/worker|Secret/);
assert.equal(more.hidden,false);
more.onclick();
assert.match(rows.items,/worker\/a/);
assert.equal(more.hidden,true);
input.value=" WORKER "; input.oninput();
assert.doesNotMatch(rows.items,/admin/);
assert.match(count.textContent,/1 of 1/);
input.value="unknown"; input.oninput();
assert.equal(rows.items,"");
assert.match(count.textContent,/No matching/);
}
`)
}
