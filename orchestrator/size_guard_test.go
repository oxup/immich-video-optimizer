package orchestrator

import (
	"testing"

	"immich-video-optimizer/config"
	"immich-video-optimizer/engine"
)

func guardCfg(enabled bool, pct int) *config.Config {
	return &config.Config{SizeGuard: enabled, MinSavingsPercent: pct}
}

func TestNewSizeGuard(t *testing.T) {
	if newSizeGuard(guardCfg(false, 10), 1000, 60) != nil {
		t.Error("expected nil guard when disabled")
	}
	if newSizeGuard(guardCfg(true, 10), 0, 60) != nil {
		t.Error("expected nil guard for unknown size")
	}
	if g := newSizeGuard(guardCfg(true, 10), 1000, 60); g.maxSize != 900 {
		t.Errorf("maxSize = %d, want 900", g.maxSize)
	}
	if g := newSizeGuard(guardCfg(true, 0), 1000, 60); g.maxSize != 999 {
		t.Errorf("maxSize with 0%% = %d, want 999", g.maxSize)
	}
	if g := newSizeGuard(guardCfg(true, 200), 1000, 60); g.maxSize != 100 {
		t.Errorf("maxSize clamped = %d, want 100", g.maxSize)
	}
}

func TestSizeGuardShouldAbort(t *testing.T) {
	g := newSizeGuard(guardCfg(true, 10), 1000, 100) // max 900, projection abort above 990
	tests := []struct {
		name  string
		prog  engine.Progress
		abort bool
	}{
		{"no size yet", engine.Progress{OutTimeSec: 50}, false},
		{"hard abort past limit", engine.Progress{TotalSize: 901, OutTimeSec: 10}, true},
		{"too early to project", engine.Progress{TotalSize: 200, OutTimeSec: 10}, false},
		{"projection within margin", engine.Progress{TotalSize: 240, OutTimeSec: 25}, false},
		{"projection above margin", engine.Progress{TotalSize: 260, OutTimeSec: 25}, true},
		{"projection fine", engine.Progress{TotalSize: 400, OutTimeSec: 50}, false},
	}
	for _, tt := range tests {
		if _, got := g.shouldAbort(tt.prog); got != tt.abort {
			t.Errorf("%s: abort = %v, want %v", tt.name, got, tt.abort)
		}
	}

	noDur := newSizeGuard(guardCfg(true, 10), 1000, 0)
	if _, got := noDur.shouldAbort(engine.Progress{TotalSize: 800, OutTimeSec: 1}); got {
		t.Error("unknown duration should only hard abort")
	}
	if _, got := noDur.shouldAbort(engine.Progress{TotalSize: 950, OutTimeSec: 1}); !got {
		t.Error("unknown duration should still hard abort")
	}
	var nilGuard *sizeGuard
	if _, got := nilGuard.shouldAbort(engine.Progress{TotalSize: 5000}); got {
		t.Error("nil guard must never abort")
	}
}

func TestSizeGuardRejectReason(t *testing.T) {
	g := newSizeGuard(guardCfg(true, 10), 1000, 100)
	cases := map[int64]string{1200: SkipReasonLarger, 1000: SkipReasonLarger, 950: SkipReasonLowSavings, 900: "", 500: ""}
	for size, want := range cases {
		if got := g.rejectReason(size); got != want {
			t.Errorf("rejectReason(%d) = %q, want %q", size, got, want)
		}
	}
	var nilGuard *sizeGuard
	if nilGuard.rejectReason(5000) != "" {
		t.Error("nil guard must accept everything")
	}
}
