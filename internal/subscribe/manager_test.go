package subscribe

import "testing"

func TestNearest(t *testing.T) {
	s := []float64{24900, 24950, 25000, 25050}
	for price, want := range map[float64]int{24000: 0, 24974: 1, 24976: 2, 25000: 2, 26000: 3} {
		if got := nearest(s, price); got != want {
			t.Errorf("price %v: got %d want %d", price, got, want)
		}
	}
}
