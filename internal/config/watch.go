package config

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/fsnotify/fsnotify"
)

const defaultWatchDebounce = 300 * time.Millisecond

// WatchOptions configures the config file Watcher.
type WatchOptions struct {
	Debounce time.Duration
	Logger   *slog.Logger
}

// Watcher watches a configuration file's parent directory for writes/renames
// and listens for SIGHUP to trigger debounced reloads.
type Watcher struct {
	path     string
	dir      string
	base     string
	debounce time.Duration
	logger   *slog.Logger
}

// NewWatcher creates a Watcher for the config file at path.
func NewWatcher(path string, opts WatchOptions) (*Watcher, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("config: resolve path %s: %w", path, err)
	}
	deb := opts.Debounce
	if deb <= 0 {
		deb = defaultWatchDebounce
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Watcher{
		path:     abs,
		dir:      filepath.Dir(abs),
		base:     filepath.Base(abs),
		debounce: deb,
		logger:   logger,
	}, nil
}

// Watch runs the file watcher and SIGHUP listener until ctx is cancelled,
// invoking onChange with the file bytes on each debounced change or SIGHUP.
func (w *Watcher) Watch(ctx context.Context, onChange func([]byte)) error {
	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		return fmt.Errorf("config: create fsnotify watcher: %w", err)
	}
	defer func() { _ = fsw.Close() }()

	if err := fsw.Add(w.dir); err != nil {
		return fmt.Errorf("config: watch dir %s: %w", w.dir, err)
	}

	sighupCh := make(chan os.Signal, 1)
	signal.Notify(sighupCh, syscall.SIGHUP)
	defer signal.Stop(sighupCh)

	var timer *time.Timer
	var timerCh <-chan time.Time
	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timerCh = nil
		}
	}
	defer stopTimer()

	for {
		select {
		case <-ctx.Done():
			return nil

		case ev, ok := <-fsw.Events:
			if !ok {
				return nil
			}
			if filepath.Base(ev.Name) != w.base {
				continue
			}
			if ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename) == 0 {
				continue
			}
			if timer == nil {
				timer = time.NewTimer(w.debounce)
			} else {
				stopTimer()
				timer.Reset(w.debounce)
			}
			timerCh = timer.C

		case watchErr, ok := <-fsw.Errors:
			if !ok {
				return nil
			}
			w.logger.Warn("config watcher error", "error", watchErr.Error())

		case <-timerCh:
			timerCh = nil
			w.HandleSignal(onChange)

		case <-sighupCh:
			stopTimer()
			w.HandleSignal(onChange)
		}
	}
}

// HandleSignal reads the config file immediately and invokes onChange.
// Exported so SIGHUP handling can be invoked directly in tests.
func (w *Watcher) HandleSignal(onChange func([]byte)) {
	data, err := os.ReadFile(w.path)
	if err != nil {
		w.logger.Error("config reload read failed", "error", err.Error())
		return
	}
	onChange(data)
}
