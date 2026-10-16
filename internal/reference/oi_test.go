package reference

import "testing"

func TestPrevOIUsesLatestDayBeforeToday(t *testing.T) {
	dir := t.TempDir()
	SaveOI(dir, "2099-01-01", map[string]int64{"A": 1})
	SaveOI(dir, "2099-01-02", map[string]int64{"A": 2})
	SaveOI(dir, "2099-01-03", map[string]int64{"A": 3})
	oi, file := LoadPrevOI(dir, "2099-01-03")
	if oi["A"] != 2 || file != "oi-2099-01-02.json" {
		t.Fatalf("%v %s", oi, file)
	}
}
