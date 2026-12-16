package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"time"

	"immich-video-optimizer/config"
	"immich-video-optimizer/immich"
	"immich-video-optimizer/orchestrator"
)

type headlessPipeline interface {
	ScanVideosWithContext(context.Context, string, float64) (*immich.QueryResult, error)
	Run(context.Context, []immich.Asset, chan<- interface{})
}

func startHeadless(ctx context.Context, out io.Writer, cfg *config.Config) error {
	threshold, err := validateHeadlessConfig(cfg)
	if err != nil {
		return err
	}
	pipeline, err := orchestrator.NewPipeline(cfg)
	if err != nil {
		return fmt.Errorf("initialize pipeline: %w", err)
	}
	return runHeadless(ctx, out, pipeline, cfg.ThresholdMode, threshold)
}

func validateHeadlessConfig(cfg *config.Config) (float64, error) {
	if cfg.URL == "" || len(cfg.Tokens()) == 0 {
		return 0, errors.New("config.yaml must supply url and api_key or api_keys")
	}
	for _, field := range []struct{ name, value string }{
		{"date_after", cfg.DateAfter},
		{"date_before", cfg.DateBefore},
	} {
		if field.value != "" {
			if _, err := time.Parse(time.DateOnly, field.value); err != nil {
				return 0, fmt.Errorf("%s in config.yaml must be YYYY-MM-DD or empty", field.name)
			}
		}
	}
	if cfg.ThresholdMode == config.ThresholdModeDisabled {
		return 0, nil
	}
	threshold, err := strconv.ParseFloat(cfg.SizeThreshold, 64)
	if err != nil || math.IsNaN(threshold) || math.IsInf(threshold, 0) || threshold < 0 {
		return 0, errors.New("size_threshold in config.yaml must be a finite, non-negative number")
	}
	return threshold, nil
}

func runHeadless(ctx context.Context, out io.Writer, pipeline headlessPipeline, mode string, threshold float64) error {
	fmt.Fprintf(out, "Scanning Immich (threshold mode: %s)\n", mode)
	result, err := pipeline.ScanVideosWithContext(ctx, mode, threshold)
	if err != nil {
		return fmt.Errorf("scan videos: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	fmt.Fprintf(out, "Found %d candidates\n", len(result.Videos))
	if result.ScaledNotEvaluated > 0 {
		fmt.Fprintf(out, "Not evaluated: %d (kept); metadata refresh requested for %d\n",
			result.ScaledNotEvaluated, result.MetadataRefreshRequested)
	}
	if result.MetadataRefreshError != "" {
		fmt.Fprintln(out, "Warning: some metadata refresh requests failed; see the log for details")
	}
	if len(result.Videos) == 0 {
		return nil
	}

	events := make(chan interface{}, 100)
	go pipeline.Run(ctx, result.Videos, events)
	var completed, skipped, failed int
	var done *orchestrator.PipelineDoneMsg
	for event := range events {
		switch msg := event.(type) {
		case orchestrator.PipelineVideoCompleteMsg:
			name := msg.VideoName
			if name == "" {
				name = msg.VideoID
			}
			switch {
			case msg.Err != nil:
				failed++
				fmt.Fprintf(out, "Failed %q: %v\n", name, msg.Err)
			case msg.Skipped:
				skipped++
				fmt.Fprintf(out, "Skipped %q: %s\n", name, msg.SkipReason)
			default:
				completed++
				fmt.Fprintf(out, "Optimized %q\n", name)
			}
		case orchestrator.PipelineDoneMsg:
			done = &msg
		}
	}
	fmt.Fprintf(out, "This run: %d optimized, %d skipped, %d failed\n", completed, skipped, failed)
	if err := ctx.Err(); err != nil {
		return err
	}
	if done == nil {
		return errors.New("optimization pipeline ended without reporting a result")
	}
	if done.Err != nil {
		return done.Err
	}
	if done.Paused {
		return errors.New("optimization paused")
	}
	if failed > 0 {
		return fmt.Errorf("optimization failed for %d videos", failed)
	}
	return nil
}
