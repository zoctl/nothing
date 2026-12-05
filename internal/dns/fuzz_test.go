package dns

import "testing"

func FuzzHandle(f *testing.F) {
	z := zone()
	f.Add([]byte{0, 1, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 3, 'w', 'e', 'b', 7, 'n', 'o', 't', 'h', 'i', 'n', 'g', 0, 0, 1, 0, 1})
	f.Add([]byte{0, 1, 1, 0, 0, 1, 0, 0, 0, 0, 0, 1, 5, '_', 'h', 't', 't', 'p', 4, '_', 't', 'c', 'p', 3, 'w', 'e', 'b', 7, 'n', 'o', 't', 'h', 'i', 'n', 'g', 0, 0, 33, 0, 1, 0, 0, 41, 4, 0, 0, 0, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, msg []byte) {
		if out := z.Handle(msg, true); len(out) > 4096 {
			t.Fatalf("a UDP answer of %d bytes", len(out))
		}
		z.Handle(msg, false)
	})
}
