package engine

import (
	"strings"
	"testing"
)

func TestScanFFmpegOutput_SizeAndOutTime(t *testing.T) {
	input := strings.Join([]string{
		"frame=10", "out_time_us=2500000", "out_time_ms=2500000", "out_time=00:00:02.500000",
		"total_size=N/A", "progress=continue",
		"frame=20", "out_time_us=5000000", "out_time_ms=5000000", "out_time=00:00:05.000000",
		"total_size=1048576", "progress=end",
	}, "\n")
	var got []Progress
	ScanFFmpegOutput(strings.NewReader(input), func(p Progress) { got = append(got, p) })
	if len(got) != 2 {
		t.Fatalf("expected 2 progress updates, got %d", len(got))
	}
	if got[0].TotalSize != 0 || got[0].OutTimeSec != 2.5 {
		t.Errorf("first update: got size=%d time=%v", got[0].TotalSize, got[0].OutTimeSec)
	}
	if got[1].TotalSize != 1048576 || got[1].OutTimeSec != 5 {
		t.Errorf("second update: got size=%d time=%v", got[1].TotalSize, got[1].OutTimeSec)
	}
}

func TestScanFFmpegOutput_ClockFallback(t *testing.T) {
	input := "out_time=01:02:03.500000\ntotal_size=42\nprogress=continue\n"
	var got Progress
	ScanFFmpegOutput(strings.NewReader(input), func(p Progress) { got = p })
	if got.OutTimeSec != 3723.5 || got.TotalSize != 42 {
		t.Errorf("got time=%v size=%d", got.OutTimeSec, got.TotalSize)
	}
}
