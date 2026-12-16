package orchestrator

import (
	"errors"

	"immich-video-optimizer/config"
	"immich-video-optimizer/engine"
)

// Size Guard skip reasons persisted in the session and shown in the UI.
const (
	SkipReasonLarger       = "transcoded file larger"
	SkipReasonLowSavings   = "savings below threshold"
	SkipReasonAbortedEarly = "aborted early: projected savings below threshold"
)

const (
	// sizeGuardMinProgress is the share of the duration that must be encoded before a projection is trusted.
	sizeGuardMinProgress = 0.25
	// sizeGuardProjectionMargin tolerates bitrate swings in the remaining part of the video.
	// A projection must exceed the allowed size by this factor before encoding is aborted.
	sizeGuardProjectionMargin = 1.10
)

var errSizeGuardAbort = errors.New("size guard: projected output exceeds allowed size")

// sizeGuard decides whether a transcode is worth keeping, both during encoding and on the final file.
type sizeGuard struct {
	origSize    int64
	maxSize     int64 // largest accepted output size in bytes
	durationSec float64
	minPercent  int
}

// newSizeGuard returns nil when Size Guard is disabled or the original size is unknown.
func newSizeGuard(cfg *config.Config, origSize int64, durationSec float64) *sizeGuard {
	if cfg == nil || !cfg.SizeGuard || origSize <= 0 {
		return nil
	}
	pct := cfg.MinSavingsPercent
	if pct < 0 {
		pct = 0
	}
	if pct > config.MaxMinSavingsPercent {
		pct = config.MaxMinSavingsPercent
	}
	maxSize := origSize * int64(100-pct) / 100
	if pct == 0 || maxSize >= origSize {
		maxSize = origSize - 1
	}
	return &sizeGuard{origSize: origSize, maxSize: maxSize, durationSec: durationSec, minPercent: pct}
}

// projected estimates the final output size from the bytes written so far. Returns 0 if unknown.
func (g *sizeGuard) projected(prog engine.Progress) int64 {
	if g.durationSec <= 0 || prog.OutTimeSec <= 0 || prog.TotalSize <= 0 {
		return 0
	}
	ratio := prog.OutTimeSec / g.durationSec
	if ratio >= 1 {
		return prog.TotalSize
	}
	return int64(float64(prog.TotalSize) / ratio)
}

// shouldAbort reports whether encoding can be stopped because the result will not be accepted,
// together with the best size estimate for reporting.
func (g *sizeGuard) shouldAbort(prog engine.Progress) (int64, bool) {
	if g == nil || prog.TotalSize <= 0 {
		return 0, false
	}
	est := g.projected(prog)
	// The output only grows, so once it is past the limit the final file cannot be accepted.
	if prog.TotalSize > g.maxSize {
		if est < prog.TotalSize {
			est = prog.TotalSize
		}
		return est, true
	}
	if est > 0 && prog.OutTimeSec >= g.durationSec*sizeGuardMinProgress &&
		float64(est) > float64(g.maxSize)*sizeGuardProjectionMargin {
		return est, true
	}
	return 0, false
}

// rejectReason returns a skip reason when the final output is not accepted, or "" when it is.
func (g *sizeGuard) rejectReason(finalSize int64) string {
	if g == nil {
		return ""
	}
	if finalSize >= g.origSize {
		return SkipReasonLarger
	}
	if finalSize > g.maxSize {
		return SkipReasonLowSavings
	}
	return ""
}
