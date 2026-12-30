package ids

import (
	"path/filepath"
	"sync"
	"testing"
)

func TestReadOrCreateAgrees(t *testing.T) {
	p := filepath.Join(t.TempDir(), "sub", "id")
	var mu sync.Mutex
	got := map[string]bool{}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, err := ReadOrCreate(p)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			got[id] = true
			mu.Unlock()
		}()
	}
	wg.Wait()
	if len(got) != 1 {
		t.Fatalf("callers disagree: %v", got)
	}
}
