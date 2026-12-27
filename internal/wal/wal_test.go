package wal

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"eventengine/internal/event"
)

type rec struct {
	accepts  []event.Event
	outcomes map[uint64]byte
}

func load(t *testing.T, path string) rec {
	t.Helper()
	r := rec{outcomes: map[uint64]byte{}}
	err := Recover(path, func(ev event.Event) { r.accepts = append(r.accepts, ev) },
		func(k byte, id uint64) { r.outcomes[id] = k })
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	l, err := Open(path, Group)
	if err != nil {
		t.Fatal(err)
	}
	evs := []event.Event{{ID: 1, From: 2, To: 3, Amount: 40}, {ID: 9, From: 5, To: 6, Amount: 7}}
	tk, err := l.AppendAccepts(evs)
	if err != nil || l.Wait(tk) != nil {
		t.Fatal("append failed")
	}
	l.AppendOutcomes(KindCommit, []uint64{1})
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	r := load(t, path)
	if len(r.accepts) != 2 || r.accepts[0] != evs[0] || r.accepts[1] != evs[1] {
		t.Fatalf("accepts %+v", r.accepts)
	}
	if r.outcomes[1] != KindCommit || len(r.outcomes) != 1 {
		t.Fatalf("outcomes %+v", r.outcomes)
	}
}

func TestTornTailTruncated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	l, _ := Open(path, Buffered)
	l.AppendAccepts([]event.Event{{ID: 1, From: 1, To: 2, Amount: 1}})
	l.Close()
	good, _ := os.Stat(path)

	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	f.Write([]byte{recAccept, 1, 2, 3, 4, 5})
	f.Close()

	r := load(t, path)
	if len(r.accepts) != 1 {
		t.Fatalf("accepts %d", len(r.accepts))
	}
	if st, _ := os.Stat(path); st.Size() != good.Size() {
		t.Fatalf("size %d want %d", st.Size(), good.Size())
	}
}

func TestCorruptRecordStopsReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	l, _ := Open(path, Buffered)
	l.AppendAccepts([]event.Event{{ID: 1, From: 1, To: 2, Amount: 1}, {ID: 2, From: 1, To: 2, Amount: 1}})
	l.Close()
	b, _ := os.ReadFile(path)
	b[acceptSize+3] ^= 0xff
	os.WriteFile(path, b, 0o644)
	if r := load(t, path); len(r.accepts) != 1 {
		t.Fatalf("accepts %d", len(r.accepts))
	}
}

func TestConcurrentAppendersAllDurable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	l, _ := Open(path, Ack)
	const writers, per = 8, 250
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				tk, err := l.AppendAccepts([]event.Event{{ID: uint64(w*per + i), From: 1, To: 2, Amount: 1}})
				if err != nil || l.Wait(tk) != nil {
					t.Error("append failed")
					return
				}
			}
		}(w)
	}
	wg.Wait()
	l.Abort()
	if r := load(t, path); len(r.accepts) != writers*per {
		t.Fatalf("recovered %d want %d", len(r.accepts), writers*per)
	}
}

func TestAppendAfterAbort(t *testing.T) {
	l, _ := Open(filepath.Join(t.TempDir(), "log"), Group)
	l.Abort()
	if _, err := l.AppendAccepts([]event.Event{{ID: 1}}); err == nil {
		t.Fatal("append after abort succeeded")
	}
}

func TestConcurrentAppendAndCloseStress(t *testing.T) {
	dir := t.TempDir()
	modes := []Mode{Buffered, Group, Ack}
	for iter := 0; iter < 60; iter++ {
		path := filepath.Join(dir, "log-"+strconv.Itoa(iter))
		mode := modes[iter%len(modes)]
		l, err := Open(path, mode)
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		const writers = 8
		for w := 0; w < writers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for i := 0; i < 200; i++ {
					id := uint64(w*200 + i + 1)
					tk, err := l.AppendAccepts([]event.Event{{ID: id, From: 1, To: 2, Amount: 1}})
					if err != nil {
						if !errors.Is(err, ErrClosed) {
							t.Errorf("unexpected append accept err: %v", err)
						}
						return
					}
					if mode == Ack && i%8 == 0 {
						if err := l.Wait(tk); err != nil && !errors.Is(err, ErrClosed) {
							t.Errorf("unexpected wait err: %v", err)
							return
						}
					}
					if _, err := l.AppendOutcomes(KindCommit, []uint64{id}); err != nil {
						if !errors.Is(err, ErrClosed) {
							t.Errorf("unexpected append outcome err: %v", err)
						}
						return
					}
				}
			}(w)
		}
		if iter%3 != 0 {
			time.Sleep(time.Duration(iter%5) * 100 * time.Microsecond)
		}
		wantCloses := 1
		if iter%2 == 0 {
			wantCloses = 2
		}
		closed := make(chan error, wantCloses)
		for c := 0; c < wantCloses; c++ {
			go func() { closed <- l.Close() }()
		}
		for c := 0; c < wantCloses; c++ {
			select {
			case err := <-closed:
				if err != nil {
					t.Fatalf("iter %d close error: %v", iter, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("iter %d: Close() deadlocked", iter)
			}
		}
		wg.Wait()
		_ = load(t, path)
	}
}

type failFile struct {
	mu           sync.Mutex
	writeErr     error
	syncErr      error
	closeErr     error
	closeStarted chan struct{}
	closeRelease chan struct{}
	closes       int
	closed       bool
	writes       int
}

func (f *failFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.writeErr != nil {
		return 0, f.writeErr
	}
	f.writes += len(p)
	return len(p), nil
}

func (f *failFile) Sync() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.syncErr
}

func (f *failFile) Close() error {
	f.mu.Lock()
	f.closes++
	started := f.closeStarted
	release := f.closeRelease
	err := f.closeErr
	f.mu.Unlock()
	if started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}
	if release != nil {
		<-release
	}
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	return err
}

func (f *failFile) closeState() (int, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closes, f.closed
}

func (f *failFile) setWriteErr(err error) {
	f.mu.Lock()
	f.writeErr = err
	f.mu.Unlock()
}

func (f *failFile) setSyncErr(err error) {
	f.mu.Lock()
	f.syncErr = err
	f.mu.Unlock()
}

func TestWriteAndSyncFailureSurfaced(t *testing.T) {
	errDisk := errors.New("injected disk failure")

	t.Run("write", func(t *testing.T) {
		ff := &failFile{}
		l := openLog(ff, Ack)
		tk1, err := l.AppendAccepts([]event.Event{{ID: 1, From: 1, To: 2, Amount: 10}})
		if err != nil || l.Wait(tk1) != nil {
			t.Fatalf("first append failed: %v", err)
		}

		ff.setWriteErr(errDisk)
		tk2, err := l.AppendAccepts([]event.Event{{ID: 2, From: 1, To: 2, Amount: 10}})
		if err != nil {
			t.Fatalf("second append unexpected immediate error: %v", err)
		}
		if err := l.Wait(tk2); !errors.Is(err, errDisk) {
			t.Fatalf("Wait got %v want %v", err, errDisk)
		}
		l.mu.Lock()
		synced := l.synced
		l.mu.Unlock()
		if synced != tk1 {
			t.Fatalf("synced advanced to %d on write failure, want %d", synced, tk1)
		}
		if err := l.Err(); !errors.Is(err, errDisk) {
			t.Fatalf("Err() got %v want %v", err, errDisk)
		}
		if _, err := l.AppendOutcomes(KindCommit, []uint64{1}); !errors.Is(err, errDisk) {
			t.Fatalf("subsequent AppendOutcomes got %v want %v", err, errDisk)
		}
		if err := l.Close(); !errors.Is(err, errDisk) {
			t.Fatalf("Close got %v want %v", err, errDisk)
		}
	})

	t.Run("sync", func(t *testing.T) {
		ff := &failFile{}
		l := openLog(ff, Group)
		ff.setSyncErr(errDisk)
		tk, err := l.AppendAccepts([]event.Event{{ID: 1, From: 1, To: 2, Amount: 10}})
		if err != nil {
			t.Fatalf("append unexpected immediate error: %v", err)
		}
		if err := l.Wait(tk); !errors.Is(err, errDisk) {
			t.Fatalf("Wait got %v want %v", err, errDisk)
		}
		l.mu.Lock()
		synced := l.synced
		l.mu.Unlock()
		if synced != 0 {
			t.Fatalf("synced advanced to %d on sync failure, want 0", synced)
		}
		if err := l.Close(); !errors.Is(err, errDisk) {
			t.Fatalf("Close got %v want %v", err, errDisk)
		}
	})
}

func TestCloseSerializesFileCloseAndRecordsError(t *testing.T) {
	errClose := errors.New("injected close failure")

	t.Run("concurrent_close", func(t *testing.T) {
		ff := &failFile{
			closeErr:     errClose,
			closeStarted: make(chan struct{}, 1),
			closeRelease: make(chan struct{}),
		}
		l := openLog(ff, Group)

		errs := make(chan error, 2)
		go func() { errs <- l.Close() }()
		<-ff.closeStarted
		go func() { errs <- l.Close() }()

		select {
		case err := <-errs:
			t.Fatalf("Close returned before file Close finished: %v", err)
		case <-time.After(20 * time.Millisecond):
		}

		close(ff.closeRelease)
		for i := 0; i < 2; i++ {
			select {
			case err := <-errs:
				if !errors.Is(err, errClose) {
					t.Fatalf("Close %d got %v want %v", i, err, errClose)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("Close %d timed out", i)
			}
		}
		if err := l.Err(); !errors.Is(err, errClose) {
			t.Fatalf("Err() got %v want %v", err, errClose)
		}
		if err := l.Close(); !errors.Is(err, errClose) {
			t.Fatalf("subsequent Close got %v want %v", err, errClose)
		}
		if n, closed := ff.closeState(); n != 1 || !closed {
			t.Fatalf("file close state: closes=%d closed=%v, want 1, true", n, closed)
		}
	})

	t.Run("close_waits_for_abort_file_close", func(t *testing.T) {
		ff := &failFile{
			closeStarted: make(chan struct{}, 1),
			closeRelease: make(chan struct{}),
		}
		l := openLog(ff, Group)

		abortDone := make(chan struct{})
		go func() {
			l.Abort()
			close(abortDone)
		}()
		<-ff.closeStarted

		closeDone := make(chan error, 1)
		go func() { closeDone <- l.Close() }()

		select {
		case err := <-closeDone:
			t.Fatalf("Close returned before Abort's file Close finished: %v", err)
		case <-time.After(20 * time.Millisecond):
		}

		close(ff.closeRelease)
		select {
		case <-abortDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Abort timed out")
		}
		select {
		case err := <-closeDone:
			if !errors.Is(err, ErrClosed) {
				t.Fatalf("Close after Abort got %v want %v", err, ErrClosed)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close timed out")
		}
		if n, closed := ff.closeState(); n != 1 || !closed {
			t.Fatalf("file close state: closes=%d closed=%v, want 1, true", n, closed)
		}
	})

	t.Run("abort_waits_for_close_file_close", func(t *testing.T) {
		ff := &failFile{
			closeStarted: make(chan struct{}, 1),
			closeRelease: make(chan struct{}),
		}
		l := openLog(ff, Group)

		closeDone := make(chan error, 1)
		go func() { closeDone <- l.Close() }()
		<-ff.closeStarted

		abortDone := make(chan struct{})
		go func() {
			l.Abort()
			close(abortDone)
		}()

		select {
		case <-abortDone:
			t.Fatal("Abort returned before Close's file Close finished")
		case <-time.After(20 * time.Millisecond):
		}

		close(ff.closeRelease)
		select {
		case <-abortDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Abort timed out")
		}
		select {
		case <-closeDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Close timed out")
		}
		if n, closed := ff.closeState(); n != 1 || !closed {
			t.Fatalf("file close state: closes=%d closed=%v, want 1, true", n, closed)
		}
	})
}
