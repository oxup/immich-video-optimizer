package main

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"immich-video-optimizer/config"
	"immich-video-optimizer/immich"
	"immich-video-optimizer/orchestrator"
)

type testHeadlessPipeline struct {
	scan func(context.Context, string, float64) (*immich.QueryResult, error)
	run  func(context.Context, []immich.Asset, chan<- interface{})
}

func (p testHeadlessPipeline) ScanVideosWithContext(ctx context.Context, mode string, threshold float64) (*immich.QueryResult, error) {
	return p.scan(ctx, mode, threshold)
}

func (p testHeadlessPipeline) Run(ctx context.Context, videos []immich.Asset, events chan<- interface{}) {
	defer close(events)
	p.run(ctx, videos, events)
}

func TestHeadlessProcessesAllCandidates(t *testing.T) {
	videos := []immich.Asset{{ID: "one", AccountID: "a"}, {ID: "two", AccountID: "b"}, {ID: "three", AccountID: "b"}}
	for _, failure := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "video_failure"}[failure], func(t *testing.T) {
			ctx := context.Background()
			pipeline := testHeadlessPipeline{
				scan: func(_ context.Context, mode string, threshold float64) (*immich.QueryResult, error) {
					if mode != config.ThresholdModeScaled || threshold != 25 {
						t.Errorf("scan got mode %q and threshold %v", mode, threshold)
					}
					return &immich.QueryResult{Videos: videos, ScaledNotEvaluated: 1, MetadataRefreshRequested: 1}, nil
				},
				run: func(_ context.Context, got []immich.Asset, events chan<- interface{}) {
					if !reflect.DeepEqual(got, videos) {
						t.Errorf("pipeline did not receive all scanned candidates: %v", got)
					}
					events <- orchestrator.PipelineVideoCompleteMsg{VideoID: "one"}
					events <- orchestrator.PipelineVideoCompleteMsg{VideoID: "two", Skipped: true, SkipReason: "already HEVC"}
					third := orchestrator.PipelineVideoCompleteMsg{VideoID: "three"}
					if failure {
						third.Err = errors.New("transcode failed")
					}
					events <- third
					events <- orchestrator.PipelineDoneMsg{}
				},
			}
			var out bytes.Buffer
			err := runHeadless(ctx, &out, pipeline, config.ThresholdModeScaled, 25)
			if (err != nil) != failure {
				t.Fatalf("unexpected run error: %v", err)
			}
			want := "2 optimized, 1 skipped, 0 failed"
			if failure {
				want = "1 optimized, 1 skipped, 1 failed"
			}
			if !strings.Contains(out.String(), "Found 3 candidates") || !strings.Contains(out.String(), want) {
				t.Errorf("unexpected summary: %s", &out)
			}
		})
	}
}

func TestHeadlessDoesNotRunWhenScanReturnsNoCandidatesOrFails(t *testing.T) {
	scanErr := errors.New("scan failed")
	for _, err := range []error{nil, scanErr} {
		var out bytes.Buffer
		pipeline := testHeadlessPipeline{
			scan: func(context.Context, string, float64) (*immich.QueryResult, error) {
				return &immich.QueryResult{}, err
			},
		}
		if got := runHeadless(context.Background(), &out, pipeline, config.ThresholdModeDisabled, 0); !errors.Is(got, err) {
			t.Errorf("run error = %v; want %v", got, err)
		}
		if err == nil && !strings.Contains(out.String(), "Found 0 candidates") {
			t.Errorf("expected empty scan summary: %s", &out)
		}
	}
}

func TestValidateHeadlessConfig(t *testing.T) {
	cfg := config.DefaultConfig()
	if _, err := validateHeadlessConfig(cfg); err == nil {
		t.Fatal("expected credentials to be required")
	}
	cfg.URL, cfg.APIKeys = "https://immich.example.test", []string{"test-key"}
	for _, threshold := range []string{"-1", "invalid", "NaN", "Inf"} {
		cfg.SizeThreshold = threshold
		if _, err := validateHeadlessConfig(cfg); err == nil {
			t.Errorf("expected size_threshold %q to be rejected", threshold)
		}
	}
	cfg.SizeThreshold = "25"
	if got, err := validateHeadlessConfig(cfg); got != 25 || err != nil {
		t.Errorf("expected threshold 25, got %v, %v", got, err)
	}
	cfg.DateBefore = "2026-02-31"
	if _, err := validateHeadlessConfig(cfg); err == nil {
		t.Error("expected invalid date filter to be rejected")
	}
}
