package main

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/spec"
)

func canaryCluster() *uiCluster {
	cl := newCluster()
	cl.objs[spec.KindRoute] = []*spec.Object{
		obj(spec.KindRoute, "split", "", `{"host":"web.example.com","service":"web","canaryPercent":10,"canaryService":"web-next","port":"http"}`, `{}`),
		obj(spec.KindRoute, "plain", "", `{"host":"plain.example.com","service":"web","port":"http"}`, `{}`),
	}
	return cl
}

func TestCanaryGet(t *testing.T) {
	cl := canaryCluster()
	for _, tc := range []struct {
		args    []string
		missing bool
	}{
		{[]string{"routes"}, false},
		{[]string{"-l", "group=blue"}, false},
		{nil, true},
	} {
		var out strings.Builder
		if err := get(context.Background(), &out, cl.client(), tc.args); err != nil {
			t.Fatal(err)
		}
		s := out.String()
		if !strings.Contains(s, "web + 10% web-next") || strings.Contains(s, "(missing)") != tc.missing {
			t.Errorf("get %v:\n%s", tc.args, s)
		}
		if !strings.Contains(strings.Join(strings.Fields(s), " "), "plain plain.example.com web http") {
			t.Errorf("plain route changed:\n%s", s)
		}
	}
}

func TestCanaryUI(t *testing.T) {
	cl := canaryCluster()
	cl.objs[spec.KindInstance] = append(cl.objs[spec.KindInstance],
		obj(spec.KindInstance, "next-0", "Service/web-next", `{}`, `{"phase":"running"}`))
	u, _ := testUI(t, cl)
	u.root(spec.KindRoute, "web-next")
	if !slices.Contains(u.kinds(), spec.KindService) {
		t.Fatal("not watching Services for canary changes")
	}
	if s := screen(t, u); !strings.Contains(s, "web + 10% web-next (missing)") {
		t.Fatalf("missing canary not flagged:\n%s", s)
	}
	u.handle(listMsg{kind: spec.KindService, err: context.DeadlineExceeded})
	if s := screen(t, u); strings.Contains(s, "(missing)") {
		t.Fatalf("failed refresh treated as missing Service:\n%s", s)
	}
	u.handle(listMsg{kind: spec.KindService, objs: append(cl.objs[spec.KindService], obj(spec.KindService, "web-next", "", `{}`, `{}`))})
	if s := screen(t, u); strings.Contains(s, "(missing)") {
		t.Fatalf("stale canary warning:\n%s", s)
	}
	keys(u, "enter")
	if s := screen(t, u); !strings.Contains(s, "Service/web + 10% Service/web-next") || !strings.Contains(s, "web-0") || !strings.Contains(s, "next-0") || strings.Contains(s, "batch-0") {
		t.Errorf("split route instances:\n%s", s)
	}
	u.handle(listMsg{kind: spec.KindRoute, objs: cl.objs[spec.KindRoute][1:]})
	u.root(spec.KindRoute, "")
	if slices.Contains(u.kinds(), spec.KindService) {
		t.Fatal("still watching Services without a canary")
	}
	keys(u, "enter")
	if s := screen(t, u); !strings.Contains(s, "instances(Service/web)[2]") || strings.Contains(s, "next-0") {
		t.Errorf("plain route instances:\n%s", s)
	}
}
