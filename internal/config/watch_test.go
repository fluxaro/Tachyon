package config

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestWatcherDebounceAndEditorRename(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "tachyon.yaml")
	if err := os.WriteFile(cfgPath, []byte(validMinimalYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	w, err := NewWatcher(cfgPath, WatchOptions{Debounce: 250 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	doneCh := make(chan []byte, 4)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- w.Watch(ctx, func(data []byte) {
			calls.Add(1)
			doneCh <- data
		})
	}()

	// Give fsnotify a moment to register the directory watch.
	time.Sleep(30 * time.Millisecond)

	// 1. Rapid writes should coalesce into 1 reload.
	for range 10 {
		if err := os.WriteFile(cfgPath, []byte(validMinimalYAML), 0o600); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}

	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timed out waiting for debounced reload")
	}
	time.Sleep(120 * time.Millisecond)
	if got := calls.Load(); got != 1 {
		cancel()
		t.Fatalf("expected 1 coalesced reload, got %d", got)
	}

	// 2. Editor-style write-to-temp + rename over config file.
	tmpPath := filepath.Join(dir, ".tachyon.yaml.tmp")
	if err := os.WriteFile(tmpPath, []byte(validMinimalYAML+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpPath, cfgPath); err != nil {
		t.Fatal(err)
	}

	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timed out waiting for rename-over reload")
	}

	// 3. Direct SIGHUP handler invocation.
	w.HandleSignal(func(data []byte) {
		calls.Add(1)
		doneCh <- data
	})
	select {
	case <-doneCh:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("timed out waiting for HandleSignal")
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Watch returned error: %v", err)
	}
}
