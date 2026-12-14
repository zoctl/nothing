package spec

import (
	"testing"
	"time"
)

func TestCronNext(t *testing.T) {
	utc := time.UTC
	at := func(s string) time.Time {
		v, err := time.ParseInLocation("2006-01-02 15:04", s, utc)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	cases := []struct{ spec, from, want string }{
		{"*/15 * * * *", "2026-03-01 10:07", "2026-03-01 10:15"},
		{"0 3 * * *", "2026-03-01 03:00", "2026-03-02 03:00"},
		{"30 2 * * 0", "2026-03-02 00:00", "2026-03-08 02:30"}, // a Sunday
		{"0 0 1 * *", "2026-02-15 12:00", "2026-03-01 00:00"},
		{"@hourly", "2026-03-01 10:59", "2026-03-01 11:00"},
		{"0 12 * * 1-5", "2026-03-07 13:00", "2026-03-09 12:00"}, // Saturday to Monday
		{"0 0 13 * 5", "2026-03-01 00:00", "2026-03-06 00:00"},   // the 13th or a Friday
	}
	for _, c := range cases {
		cr, err := ParseCron(c.spec)
		if err != nil {
			t.Fatalf("%s: %v", c.spec, err)
		}
		if got := cr.Next(at(c.from)); !got.Equal(at(c.want)) {
			t.Errorf("%s after %s: %s, want %s", c.spec, c.from, got.Format("2006-01-02 15:04"), c.want)
		}
	}
	// A step as large as an int holds is a step past the end, not a panic.
	for _, big := range []string{"0 0 */9223372036854775807 * *", "1/9223372036854775807 * * * *", "0 0 1-31/9223372036854775806 * *"} {
		cr, err := ParseCron(big)
		if err != nil {
			t.Fatalf("%s: %v", big, err)
		}
		if got := cr.Next(at("2026-03-10 00:00")); got.IsZero() {
			t.Errorf("%s never comes", big)
		}
	}
	for _, bad := range []string{"* * * *", "60 * * * *", "*/0 * * * *", "a * * * *", "5-1 * * * *"} {
		if _, err := ParseCron(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

// Where summer time starts at midnight there's no 00:00 that day, and the
// walk to the next day or month must still move forward.
func TestCronNextOverMidnightGap(t *testing.T) {
	for _, zone := range []string{"Africa/Cairo", "America/Santiago", "America/Havana", "Asia/Beirut"} {
		loc, err := time.LoadLocation(zone)
		if err != nil {
			t.Skipf("%s: %v", zone, err)
		}
		for _, expr := range []string{"0 12 1 * *", "30 6 * 1 *", "0 0 * * *"} {
			c, err := ParseCron(expr)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan time.Time, 1)
			go func() {
				at := time.Date(2026, 1, 1, 0, 0, 0, 0, loc)
				for range 400 { // more than a year of runs for the daily one
					next := c.Next(at)
					if !next.After(at) {
						done <- time.Time{}
						return
					}
					at = next
				}
				done <- at
			}()
			select {
			case at := <-done:
				if at.IsZero() {
					t.Fatalf("%s %q: Next didn't move forward", zone, expr)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("%s %q: Next never returned", zone, expr)
			}
		}
	}
}

// A day that no month has can't be scheduled.
func TestCronNeverMatches(t *testing.T) {
	for _, expr := range []string{"0 0 30 2 *", "0 0 31 4,6,9,11 *", "0 0 31 2 *"} {
		if _, err := ParseCron(expr); err == nil {
			t.Errorf("%q parsed, though no date matches it", expr)
		}
	}
	for _, expr := range []string{"0 0 29 2 *", "0 0 31 * *", "0 0 30 2 1"} {
		if _, err := ParseCron(expr); err != nil {
			t.Errorf("%q: %v", expr, err)
		}
	}
}
