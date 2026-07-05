package scheduler

import (
	"context"
	"testing"
	"time"
)

func TestTryAcquireSpecificKeyLocalScheduler(t *testing.T) {
	sched := NewScheduler(nil)
	ctx := context.Background()
	if err := sched.AddKey(ctx, "key1", 1); err != nil {
		t.Fatalf("AddKey key1 failed: %v", err)
	}
	acquired, err := sched.TryAcquireSpecificKey(ctx, "key1", 1)
	if err != nil {
		t.Fatalf("TryAcquireSpecificKey failed: %v", err)
	}
	if !acquired {
		t.Fatal("expected specific key to be acquired")
	}
	second, err := sched.TryAcquireSpecificKey(ctx, "key1", 1)
	if err != nil {
		t.Fatalf("second TryAcquireSpecificKey failed: %v", err)
	}
	if second {
		t.Fatal("expected concurrency limit to block second acquire")
	}
	if err := sched.ReleaseKey(ctx, "key1"); err != nil {
		t.Fatalf("ReleaseKey failed: %v", err)
	}
	if err := sched.MarkCooling(ctx, "key1", time.Minute); err != nil {
		t.Fatalf("MarkCooling failed: %v", err)
	}
	coolingAcquire, err := sched.TryAcquireSpecificKey(ctx, "key1", 1)
	if err != nil {
		t.Fatalf("TryAcquireSpecificKey while cooling failed: %v", err)
	}
	if coolingAcquire {
		t.Fatal("expected cooling key to remain unavailable")
	}
}

func TestCandidateKeysLocalSchedulerFiltersUnavailableKeys(t *testing.T) {
	sched := NewScheduler(nil)
	ctx := context.Background()
	for _, key := range []string{"key1", "key2", "key3"} {
		if err := sched.AddKey(ctx, key, 1); err != nil {
			t.Fatalf("AddKey %s failed: %v", key, err)
		}
	}
	if _, err := sched.AcquireKey(ctx, 1); err != nil {
		t.Fatalf("AcquireKey failed: %v", err)
	}
	if err := sched.MarkCooling(ctx, "key2", time.Minute); err != nil {
		t.Fatalf("MarkCooling failed: %v", err)
	}
	if err := sched.MarkDead(ctx, "key3"); err != nil {
		t.Fatalf("MarkDead failed: %v", err)
	}

	candidates, err := sched.CandidateKeys(ctx, 1)
	if err != nil {
		t.Fatalf("CandidateKeys failed: %v", err)
	}
	if len(candidates) != 0 {
		t.Fatalf("expected all keys to be filtered, got %#v", candidates)
	}
}
