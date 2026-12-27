package dedupe

import (
	"errors"
	"math/bits"
	"sync"
	"sync/atomic"

	"eventengine/internal/hash"
)

const (
	tomb     = ^uint64(0)
	maxProbe = 1024
	MaxID    = tomb - 2
)

var ErrFull = errors.New("dedupe: probe limit reached")

type Set struct {
	mu    sync.RWMutex
	_     [104]byte
	keys  []uint64
	mask  uint64
	gen   uint64
	_     [88]byte
	tombs atomic.Uint64
}

// Batch amortizes the read lock across multiple Add calls. Callers must call
// End when finished and must not call other Set methods while a Batch is open,
// because a waiting compaction blocks new read locks.
type Batch struct {
	s     *Set
	keys  []uint64
	mask  uint64
	limit int
}

func New(capacity int) *Set {
	if capacity < 8 {
		capacity = 8
	}
	n := 1 << bits.Len(uint(capacity*2-1))
	return &Set{keys: make([]uint64, n), mask: uint64(n - 1)}
}

func (s *Set) Begin() Batch {
	s.mu.RLock()
	keys := s.keys
	return Batch{s: s, keys: keys, mask: s.mask, limit: min(maxProbe, len(keys))}
}

func (b *Batch) End() {
	if b.s != nil {
		b.s.mu.RUnlock()
		b.s = nil
		b.keys = nil
	}
}

func (b *Batch) Add(id uint64) (bool, error) {
	ok, retry, seen, err := b.s.tryAddLocked(b.keys, b.mask, b.limit, id)
	if !retry {
		return ok, err
	}
	return b.addSlow(id, seen)
}

func (b *Batch) addSlow(id, seen uint64) (bool, error) {
	for {
		b.s.mu.RUnlock()
		compacted := b.s.compact(seen)
		b.s.mu.RLock()
		b.keys = b.s.keys
		if !compacted {
			return false, ErrFull
		}
		var ok, retry bool
		var err error
		ok, retry, seen, err = b.s.tryAddLocked(b.keys, b.mask, b.limit, id)
		if !retry {
			return ok, err
		}
	}
}

func (s *Set) Add(id uint64) (bool, error) {
	for {
		s.mu.RLock()
		keys := s.keys
		ok, retry, seen, err := s.tryAddLocked(keys, s.mask, min(maxProbe, len(keys)), id)
		s.mu.RUnlock()
		if !retry {
			return ok, err
		}
		if !s.compact(seen) {
			return false, ErrFull
		}
	}
}

func (s *Set) tryAddLocked(keys []uint64, mask uint64, limit int, id uint64) (ok, retry bool, seen uint64, err error) {
	k := id + 1
	i := hash.Mix(id) & mask
	sawTomb := false
	for p := 0; p < limit; p++ {
		v := atomic.LoadUint64(&keys[i])
		if v == k {
			return false, false, 0, nil
		}
		if v == 0 {
			if atomic.CompareAndSwapUint64(&keys[i], 0, k) {
				return true, false, 0, nil
			}
			v = atomic.LoadUint64(&keys[i])
			if v == k {
				return false, false, 0, nil
			}
		}
		if v == tomb {
			sawTomb = true
		}
		i = (i + 1) & mask
	}
	if sawTomb || s.tombs.Load() > 0 {
		return false, true, s.gen, nil
	}
	return false, false, 0, ErrFull
}

func (s *Set) compact(seen uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gen != seen {
		return true
	}
	if s.tombs.Load() == 0 {
		return false
	}
	next := make([]uint64, len(s.keys))
	for _, k := range s.keys {
		if k == 0 || k == tomb {
			continue
		}
		i := hash.Mix(k-1) & s.mask
		d := uint64(0)
		for next[i] != 0 {
			cur := next[i]
			cd := (i - hash.Mix(cur-1)) & s.mask
			if cd < d {
				next[i] = k
				k = cur
				d = cd
			}
			i = (i + 1) & s.mask
			d++
		}
		next[i] = k
	}
	s.keys = next
	s.tombs.Store(0)
	s.gen++
	return true
}

func (s *Set) Remove(id uint64) bool {
	s.mu.RLock()
	keys, mask := s.keys, s.mask
	removed := removeLocked(keys, mask, min(maxProbe, len(keys)), id)
	var tombs, seen uint64
	if removed {
		tombs = s.tombs.Add(1)
		seen = s.gen
	}
	s.mu.RUnlock()
	if removed && tombs >= (mask+1)/4 {
		s.compact(seen)
	}
	return removed
}

func (s *Set) RemoveBatch(ids []uint64) int {
	if len(ids) == 0 {
		return 0
	}
	s.mu.RLock()
	keys, mask := s.keys, s.mask
	limit := min(maxProbe, len(keys))
	removed := 0
	for _, id := range ids {
		if removeLocked(keys, mask, limit, id) {
			removed++
		}
	}
	var tombs, seen uint64
	if removed > 0 {
		tombs = s.tombs.Add(uint64(removed))
		seen = s.gen
	}
	s.mu.RUnlock()
	if removed > 0 && tombs >= (mask+1)/4 {
		s.compact(seen)
	}
	return removed
}

func removeLocked(keys []uint64, mask uint64, limit int, id uint64) bool {
	k := id + 1
	i := hash.Mix(id) & mask
	for p := 0; p < limit; p++ {
		switch atomic.LoadUint64(&keys[i]) {
		case k:
			return atomic.CompareAndSwapUint64(&keys[i], k, tomb)
		case 0:
			return false
		}
		i = (i + 1) & mask
	}
	return false
}

func (s *Set) Has(id uint64) bool {
	s.mu.RLock()
	keys, mask := s.keys, s.mask
	found := hasLocked(keys, mask, min(maxProbe, len(keys)), id)
	s.mu.RUnlock()
	return found
}

func hasLocked(keys []uint64, mask uint64, limit int, id uint64) bool {
	k := id + 1
	i := hash.Mix(id) & mask
	for p := 0; p < limit; p++ {
		switch atomic.LoadUint64(&keys[i]) {
		case k:
			return true
		case 0:
			return false
		}
		i = (i + 1) & mask
	}
	return false
}
