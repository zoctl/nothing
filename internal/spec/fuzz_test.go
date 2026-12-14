package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// What parses once parses again from its own JSON, to the same thing: the
// servers store an object as JSON and validate it again on every apply.
func FuzzParseYAML(f *testing.F) {
	files, _ := filepath.Glob("../../examples/*.yaml")
	for _, p := range files {
		if b, err := os.ReadFile(p); err == nil {
			f.Add(b)
		}
	}
	f.Add([]byte("kind: Service\nname: a\nspec:\n  run: {exec: sleep 1}\n  ports: [{name: http, static: 80}]\n  ready: {http: /, port: http}\n"))
	f.Add([]byte("kind: Route\nname: r\nspec: {host: a.example.com, service: a, port: http}\n"))
	f.Add([]byte("kind: Schedule\nname: s\nspec: {cron: '*/5 * * * *', job: {run: {exec: 'true'}}}\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		objs, err := ParseYAML(data)
		if err != nil {
			return
		}
		for _, o := range objs {
			b, err := json.Marshal(o)
			if err != nil {
				t.Fatalf("%s: %v", o.Ref(), err)
			}
			again, err := ParseJSON(b)
			if err != nil {
				t.Fatalf("%s parsed from YAML and not from its JSON: %v\n%s", o.Ref(), err, b)
			}
			// The first pass may drop what's empty; after it nothing moves.
			b2, _ := json.Marshal(again)
			third, err := ParseJSON(b2)
			if err != nil {
				t.Fatalf("%s parsed twice and not a third time: %v\n%s", o.Ref(), err, b2)
			}
			b3, _ := json.Marshal(third)
			if string(b2) != string(b3) {
				t.Fatalf("%s changes when parsed again:\n%s\n%s", o.Ref(), b2, b3)
			}
		}
	})
}

func FuzzCron(f *testing.F) {
	for _, s := range []string{"* * * * *", "*/5 0 1 1 *", "0 0 29 2 1", "5-10/2 */3 * jan-mar mon", "@daily", "1/9223372036854775807 * * * *"} {
		f.Add(s, int64(1700000000))
	}
	f.Fuzz(func(t *testing.T, s string, at int64) {
		c, err := ParseCron(s)
		if err != nil {
			return
		}
		from := time.Unix(at%(1<<33), 0).UTC()
		next := c.Next(from)
		if next.IsZero() {
			return
		}
		if !next.After(from) {
			t.Fatalf("%q after %s: %s", s, from, next)
		}
		if next.Second() != 0 {
			t.Fatalf("%q after %s: %s isn't on a minute", s, from, next)
		}
	})
}

func FuzzExpand(f *testing.F) {
	f.Add("a ${x} $${y} ${z")
	f.Fuzz(func(t *testing.T, s string) {
		Expand(s, func(ref string) (string, bool) { return ref, len(ref)%2 == 0 })
	})
}
