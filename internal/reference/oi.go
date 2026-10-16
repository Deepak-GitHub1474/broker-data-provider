package reference

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"time"
)

const keepDays = 7

func SaveOI(dir, date string, oi map[string]int64) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	b, err := json.Marshal(oi)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, "oi-"+date+".json")
	if err := os.WriteFile(path+".part", b, 0o644); err != nil {
		return err
	}
	return os.Rename(path+".part", path)
}

func LoadPrevOI(dir, today string) (map[string]int64, string) {
	files, _ := filepath.Glob(filepath.Join(dir, "oi-*.json"))
	sort.Strings(files)
	cutoff := "oi-" + time.Now().AddDate(0, 0, -keepDays).Format(time.DateOnly)
	var best string
	for _, f := range files {
		name := filepath.Base(f)
		if name < cutoff {
			os.Remove(f)
			continue
		}
		if name < "oi-"+today {
			best = f
		}
	}
	if best == "" {
		return nil, ""
	}
	b, err := os.ReadFile(best)
	if err != nil {
		return nil, ""
	}
	var oi map[string]int64
	if json.Unmarshal(b, &oi) != nil {
		return nil, ""
	}
	return oi, filepath.Base(best)
}
