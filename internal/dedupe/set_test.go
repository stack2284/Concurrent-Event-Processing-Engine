package dedupe

import (
	"sync"
	"sync/atomic"
	"testing"

	"eventengine/internal/hash"
)

func TestAddOnce(t *testing.T) {
	s := New(1024)
	if ok, _ := s.Add(7); !ok {
		t.Fatal("first add must win")
	}
	if ok, _ := s.Add(7); ok {
		t.Fatal("second add must lose")
	}
	if !s.Has(7) || s.Has(8) {
		t.Fatal("membership wrong")
	}
}

func TestRemoveThenAdd(t *testing.T) {
	s := New(64)
	s.Add(1)
	s.Add(2)
	if !s.Remove(1) {
		t.Fatal("remove failed")
	}
	if s.Has(1) || !s.Has(2) {
		t.Fatal("tombstone broke chain")
	}
	if ok, _ := s.Add(1); !ok {
		t.Fatal("re-add after remove must win")
	}
}

func TestConcurrentSingleWinner(t *testing.T) {
	const ids, goroutines = 50000, 8
	s := New(ids)
	var wins atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := uint64(0); id < ids; id++ {
				if ok, err := s.Add(id); err != nil {
					t.Error(err)
					return
				} else if ok {
					wins.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if wins.Load() != ids {
		t.Fatalf("wins=%d want %d", wins.Load(), ids)
	}
}

func TestFull(t *testing.T) {
	s := New(1)
	var err error
	for id := uint64(0); err == nil && id < 1<<20; id++ {
		_, err = s.Add(id)
	}
	if err != ErrFull {
		t.Fatalf("want ErrFull, got %v", err)
	}
}

func TestNewZeroCapacity(t *testing.T) {
	for _, c := range []int{-5, 0, 1} {
		s := New(c)
		if ok, err := s.Add(42); err != nil || !ok {
			t.Fatalf("cap=%d add failed: ok=%v err=%v", c, ok, err)
		}
		if !s.Has(42) {
			t.Fatalf("cap=%d Has(42) false", c)
		}
	}
}

func TestTombstoneChurnNoErrFull(t *testing.T) {
	s := New(32)
	for live := uint64(1); live <= 8; live++ {
		if ok, err := s.Add(live); err != nil || !ok {
			t.Fatalf("add live %d: ok=%v err=%v", live, ok, err)
		}
	}
	for id := uint64(100); id < 20000; id++ {
		ok, err := s.Add(id)
		if err != nil || !ok {
			t.Fatalf("churn add %d: ok=%v err=%v", id, ok, err)
		}
		if !s.Remove(id) {
			t.Fatalf("churn remove %d failed", id)
		}
	}
	for live := uint64(1); live <= 8; live++ {
		if !s.Has(live) {
			t.Fatalf("live key %d lost after compaction", live)
		}
	}

	var wg sync.WaitGroup
	const workers, rounds = 4, 2000
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			base := uint64(100000 + w*rounds)
			for i := 0; i < rounds; i++ {
				id := base + uint64(i)
				ok, err := s.Add(id)
				if err != nil || !ok {
					t.Errorf("concurrent add %d: ok=%v err=%v", id, ok, err)
					return
				}
				if !s.Remove(id) {
					t.Errorf("concurrent remove %d failed", id)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	for live := uint64(1); live <= 8; live++ {
		if !s.Has(live) {
			t.Fatalf("live key %d lost after concurrent churn", live)
		}
	}
}

func TestCompactPreservesWrappingCluster(t *testing.T) {
	s := New(1024)
	mask := s.mask

	var wrap [2]uint64
	wrapFound := 0
	slots := make([]uint64, maxProbe)
	slotFound := 0
	var churn [512]uint64
	churnFound := 0

	for id := uint64(1); wrapFound < 2 || slotFound < maxProbe || churnFound < len(churn); id++ {
		h := hash.Mix(id) & mask
		switch {
		case h == mask && wrapFound < 2:
			wrap[wrapFound] = id
			wrapFound++
		case h < maxProbe && slots[h] == 0:
			slots[h] = id
			slotFound++
		case h >= 1200 && h <= 1500 && churnFound < len(churn):
			churn[churnFound] = id
			churnFound++
		}
	}

	live := make([]uint64, 0, 2+maxProbe)
	live = append(live, wrap[0], wrap[1])
	live = append(live, slots...)
	for _, id := range live {
		if ok, err := s.Add(id); err != nil || !ok {
			t.Fatalf("add live %d: ok=%v err=%v", id, ok, err)
		}
	}
	for _, id := range churn {
		if ok, err := s.Add(id); err != nil || !ok {
			t.Fatalf("add churn %d: ok=%v err=%v", id, ok, err)
		}
		if !s.Remove(id) {
			t.Fatalf("remove churn %d failed", id)
		}
	}
	if s.gen == 0 {
		t.Fatal("expected compaction to run")
	}
	for _, id := range live {
		if !s.Has(id) {
			t.Fatalf("live key %d lost after compaction", id)
		}
		if ok, err := s.Add(id); err != nil || ok {
			t.Fatalf("re-add live key %d: ok=%v err=%v, want false, nil", id, ok, err)
		}
	}
	if !s.Remove(wrap[0]) {
		t.Fatalf("remove wrapped key %d failed after compaction", wrap[0])
	}
}

func TestBatchConcurrentSingleWinnerAndChurn(t *testing.T) {
	const ids, goroutines, chunk = 40000, 8, 64
	s := New(ids)
	var wins atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for base := uint64(0); base < ids; base += chunk {
				end := min(base+chunk, uint64(ids))
				b := s.Begin()
				for id := base; id < end; id++ {
					ok, err := b.Add(id)
					if err != nil {
						b.End()
						t.Error(err)
						return
					}
					if ok {
						wins.Add(1)
					}
				}
				b.End()
			}
		}()
	}
	wg.Wait()
	if wins.Load() != ids {
		t.Fatalf("wins=%d want %d", wins.Load(), ids)
	}
}

func TestBatchTombstoneChurnAndCompaction(t *testing.T) {
	s := New(32)
	b := s.Begin()
	for live := uint64(1); live <= 8; live++ {
		if ok, err := b.Add(live); err != nil || !ok {
			b.End()
			t.Fatalf("add live %d: ok=%v err=%v", live, ok, err)
		}
	}
	b.End()
	b.End() // idempotent

	var wg sync.WaitGroup
	const workers, rounds, batchLen = 4, 500, 4
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			var ids [batchLen]uint64
			base := uint64(100000 + w*rounds*batchLen)
			for r := 0; r < rounds; r++ {
				b := s.Begin()
				for i := 0; i < batchLen; i++ {
					id := base + uint64(r*batchLen+i)
					ids[i] = id
					ok, err := b.Add(id)
					if err != nil || !ok {
						b.End()
						t.Errorf("batch add %d: ok=%v err=%v", id, ok, err)
						return
					}
				}
				b.End()
				if n := s.RemoveBatch(ids[:]); n != batchLen {
					t.Errorf("RemoveBatch removed %d want %d", n, batchLen)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	for live := uint64(1); live <= 8; live++ {
		if !s.Has(live) {
			t.Fatalf("live key %d lost after batch churn", live)
		}
	}
}

func TestBatchFullRollbackNoDeadlock(t *testing.T) {
	s := New(8) // 16 slots
	b := s.Begin()
	for id := uint64(1); id <= 14; id++ {
		if ok, err := b.Add(id); err != nil || !ok {
			b.End()
			t.Fatalf("seed %d: ok=%v err=%v", id, ok, err)
		}
	}
	b.End()

	var added []uint64
	b = s.Begin()
	var gotErr error
	for id := uint64(15); id <= 20; id++ {
		ok, err := b.Add(id)
		if err != nil {
			gotErr = err
			break
		}
		if ok {
			added = append(added, id)
		}
	}
	b.End()
	if gotErr != ErrFull {
		t.Fatalf("got err=%v want %v", gotErr, ErrFull)
	}
	if n := s.RemoveBatch(added); n != len(added) {
		t.Fatalf("RemoveBatch removed %d want %d", n, len(added))
	}
	for _, id := range added {
		if s.Has(id) {
			t.Fatalf("rolled-back key %d still present", id)
		}
	}
}

func TestBatchMidBatchCompaction(t *testing.T) {
	s := New(8) // 16 slots; RemoveBatch compacts at 4 tombstones
	b := s.Begin()
	for id := uint64(1); id <= 16; id++ {
		if ok, err := b.Add(id); err != nil || !ok {
			b.End()
			t.Fatalf("seed %d: ok=%v err=%v", id, ok, err)
		}
	}
	b.End()

	// Remove 3 keys (< 4 threshold) so table has 13 live keys, 3 tombstones, 0 empty slots.
	if n := s.RemoveBatch([]uint64{14, 15, 16}); n != 3 {
		t.Fatalf("RemoveBatch removed %d want 3", n)
	}
	if s.gen != 0 {
		t.Fatalf("expected no compaction yet, gen=%d", s.gen)
	}

	b = s.Begin()
	for id := uint64(17); id <= 19; id++ {
		if ok, err := b.Add(id); err != nil || !ok {
			b.End()
			t.Fatalf("mid-batch add %d: ok=%v err=%v", id, ok, err)
		}
	}
	// Duplicate of an earlier live key must still be detected after mid-batch compaction.
	if ok, err := b.Add(1); err != nil || ok {
		b.End()
		t.Fatalf("duplicate after mid-batch compaction: ok=%v err=%v", ok, err)
	}
	b.End()

	if s.gen == 0 {
		t.Fatal("expected mid-batch compaction to run")
	}
	for id := uint64(1); id <= 13; id++ {
		if !s.Has(id) {
			t.Fatalf("live key %d lost", id)
		}
	}
	for id := uint64(17); id <= 19; id++ {
		if !s.Has(id) {
			t.Fatalf("new key %d missing", id)
		}
	}
}
