package spec

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Cron is a parsed five-field schedule: minute, hour, day of month, month,
// day of week (0 or 7 is Sunday). Fields take *, numbers, a-b ranges,
// lists and /step. @hourly, @daily, @weekly and @monthly work too.
type Cron struct {
	min, hour, dom, month, dow uint64
	domStar, dowStar           bool
}

var cronAliases = map[string]string{
	"@hourly":   "0 * * * *",
	"@daily":    "0 0 * * *",
	"@midnight": "0 0 * * *",
	"@weekly":   "0 0 * * 0",
	"@monthly":  "0 0 1 * *",
	"@yearly":   "0 0 1 1 *",
}

func ParseCron(s string) (*Cron, error) {
	if a, ok := cronAliases[strings.TrimSpace(s)]; ok {
		s = a
	}
	f := strings.Fields(s)
	if len(f) != 5 {
		return nil, fmt.Errorf("cron %q: want 5 fields", s)
	}
	var c Cron
	var err error
	parse := func(i, lo, hi int) uint64 {
		if err != nil {
			return 0
		}
		var bits uint64
		bits, err = cronField(f[i], lo, hi)
		if err != nil {
			err = fmt.Errorf("cron %q field %d: %w", s, i+1, err)
		}
		return bits
	}
	c.min = parse(0, 0, 59)
	c.hour = parse(1, 0, 23)
	c.dom = parse(2, 1, 31)
	c.month = parse(3, 1, 12)
	c.dow = parse(4, 0, 7)
	if err != nil {
		return nil, err
	}
	if c.dow&(1<<7) != 0 {
		c.dow |= 1
	}
	c.domStar = strings.HasPrefix(f[2], "*")
	c.dowStar = strings.HasPrefix(f[4], "*")
	if !c.possible() {
		return nil, fmt.Errorf("cron %q: no month in it has that day", s)
	}
	return &c, nil
}

func cronField(s string, lo, hi int) (uint64, error) {
	var bits uint64
	for _, part := range strings.Split(s, ",") {
		step := 1
		if r, st, ok := strings.Cut(part, "/"); ok {
			n, err := strconv.Atoi(st)
			if err != nil || n < 1 {
				return 0, fmt.Errorf("bad step %q", st)
			}
			// A step past the end of the field picks its first value, as one
			// just past it does: the count below can't run over an int.
			step, part = min(n, hi+1), r
		}
		from, to := lo, hi
		switch {
		case part == "*":
		case strings.Contains(part, "-"):
			a, b, _ := strings.Cut(part, "-")
			x, err1 := strconv.Atoi(a)
			y, err2 := strconv.Atoi(b)
			if err1 != nil || err2 != nil {
				return 0, fmt.Errorf("bad range %q", part)
			}
			from, to = x, y
		default:
			x, err := strconv.Atoi(part)
			if err != nil {
				return 0, fmt.Errorf("bad value %q", part)
			}
			from, to = x, x
			if step > 1 {
				to = hi
			}
		}
		if from < lo || to > hi || from > to {
			return 0, fmt.Errorf("%q is outside %d-%d", part, lo, hi)
		}
		for v := from; v <= to; v += step {
			bits |= 1 << v
		}
	}
	return bits, nil
}

// possible is false when the day of month can never come: 30 February,
// 31 April. With a day of week beside it either one matching is enough.
func (c *Cron) possible() bool {
	if c.domStar || !c.dowStar {
		return true
	}
	days := [13]int{0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}
	for m := 1; m <= 12; m++ {
		if c.month&(1<<m) != 0 && c.dom&(1<<(days[m]+1)-1) != 0 {
			return true
		}
	}
	return false
}

// Next is the first time after t that matches, in t's location, or the
// zero time when nothing does in five years.
func (c *Cron) Next(t time.Time) time.Time {
	t = t.Truncate(time.Minute).Add(time.Minute)
	limit := t.AddDate(5, 0, 0)
	// to moves on to a wall clock time. Where summer time starts at
	// midnight that time doesn't exist and time.Date may give one before
	// t, so the walk goes on an hour at a time until it's past the gap.
	to := func(year int, month time.Month, day, hour int) {
		next := time.Date(year, month, day, hour, 0, 0, 0, t.Location())
		if !next.After(t) {
			next = t.Truncate(time.Hour).Add(time.Hour)
		}
		t = next
	}
	for t.Before(limit) {
		if c.month&(1<<uint(t.Month())) == 0 {
			to(t.Year(), t.Month()+1, 1, 0)
			continue
		}
		if !c.dayMatches(t) {
			to(t.Year(), t.Month(), t.Day()+1, 0)
			continue
		}
		if c.hour&(1<<uint(t.Hour())) == 0 {
			to(t.Year(), t.Month(), t.Day(), t.Hour()+1)
			continue
		}
		if c.min&(1<<uint(t.Minute())) == 0 {
			t = t.Add(time.Minute)
			continue
		}
		return t
	}
	return time.Time{}
}

// dayMatches follows cron: when both day fields are restricted, either
// matching is enough.
func (c *Cron) dayMatches(t time.Time) bool {
	dom := c.dom&(1<<uint(t.Day())) != 0
	dow := c.dow&(1<<uint(t.Weekday())) != 0
	if c.domStar || c.dowStar {
		return dom && dow
	}
	return dom || dow
}
