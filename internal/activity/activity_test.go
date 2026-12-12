package activity

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestTracker(t *testing.T) {
	tr := New()
	if running, idle := tr.Snapshot(); running != 0 || idle < 0 || idle > time.Second {
		t.Fatalf("new tracker: running %d, idle %v", running, idle)
	}

	end1 := tr.Begin()
	end2 := tr.Begin()
	if running, _ := tr.Snapshot(); running != 2 {
		t.Fatalf("running = %d, want 2", running)
	}
	end1()
	end1() // a second call must not count twice
	if running, _ := tr.Snapshot(); running != 1 {
		t.Fatalf("running = %d, want 1", running)
	}
	end2()
	time.Sleep(20 * time.Millisecond)
	running, idle := tr.Snapshot()
	if running != 0 || idle < 20*time.Millisecond {
		t.Fatalf("after end: running %d, idle %v", running, idle)
	}
}

func TestSnapshotAtLastEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := New()
		for range 1000 {
			end := tr.Begin()
			time.Sleep(time.Hour)
			go end()
			for {
				n, idle := tr.Snapshot()
				if n == 0 {
					if idle != 0 {
						t.Fatalf("just finished, idle for %v", idle)
					}
					break
				}
				if n != 1 || idle != time.Hour {
					t.Fatalf("running %d, idle %v", n, idle)
				}
				synctest.Wait()
			}
		}
	})
}

func TestNilTracker(t *testing.T) {
	var tr *Tracker
	tr.Begin()()
	if running, idle := tr.Snapshot(); running != 0 || idle != 0 {
		t.Fatalf("nil tracker: running %d, idle %v", running, idle)
	}
}
