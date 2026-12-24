package querywatch

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestAsyncSinkDropsWhenFullAndFlushesOnClose(t *testing.T) {
	gate := make(chan struct{})
	var mu sync.Mutex
	var got []int
	var errs int
	sink := NewAsyncSink(SinkConfig{
		QueueSize: 2,
		Write: func(a Alert) error {
			<-gate
			mu.Lock()
			got = append(got, a.Count)
			mu.Unlock()
			if a.Count == 99 {
				return errors.New("boom")
			}
			return nil
		},
		OnError: func(error) {
			mu.Lock()
			errs++
			mu.Unlock()
		},
	})

	// First alert gets picked up and blocks on gate; next two fill buffer; fourth drops.
	sink.Enqueue(Alert{Count: 1})
	time.Sleep(10 * time.Millisecond)
	ok2 := sink.Enqueue(Alert{Count: 2})
	ok3 := sink.Enqueue(Alert{Count: 99})
	ok4 := sink.Enqueue(Alert{Count: 4})
	if !ok2 || !ok3 {
		t.Fatalf("expected buffer slots to accept alerts: ok2=%v ok3=%v", ok2, ok3)
	}
	if ok4 {
		t.Fatal("expected full queue to drop without blocking")
	}
	if sink.Dropped() != 1 {
		t.Fatalf("Dropped = %d, want 1", sink.Dropped())
	}

	close(gate)
	sink.Close()
	sink.Close()

	if sink.Enqueue(Alert{Count: 5}) {
		t.Fatal("expected Enqueue after Close to return false")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 99 || errs != 1 {
		t.Fatalf("got=%v errs=%d, want [1 2 99] and 1 err", got, errs)
	}
}
