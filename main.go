package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"immich-video-optimizer/config"
	"immich-video-optimizer/logger"
	"immich-video-optimizer/orchestrator"
	"immich-video-optimizer/tui"
	"immich-video-optimizer/version"
)

func main() {
	configFlag := flag.Bool("config", false, "Open the interactive terminal configuration form")
	flag.BoolVar(configFlag, "c", false, "Open the interactive terminal configuration form (shorthand)")
	versionFlag := flag.Bool("version", false, "Print version information and check for updates")
	flag.BoolVar(versionFlag, "v", false, "Print version information and check for updates (shorthand)")
	headlessFlag := flag.Bool("headless", false, "Use config.yaml to scan and optimize all candidates without prompts")
	flag.Parse()

	if *headlessFlag && (*configFlag || *versionFlag || flag.NArg() != 0) {
		fmt.Fprintln(os.Stderr, "--headless takes no arguments and cannot be combined with --config or --version")
		os.Exit(2)
	}

	if *versionFlag {
		fmt.Printf("immich-video-optimizer %s\n", version.Current)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		info, err := version.CheckLatestRelease(ctx, version.ReleaseRepo, version.Current)
		if err == nil && info != nil && info.HasUpdate {
			fmt.Printf("✨ New version available: %s (current: %s)\n", info.LatestVersion, info.CurrentVersion)
			fmt.Printf("Download at: %s\n", info.ReleaseURL)
		}
		return
	}

	loadConfig := config.LoadConfig
	if *headlessFlag {
		loadConfig = config.LoadRequiredConfig
	}
	cfg, err := loadConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to load configuration: %v\n", err)
		os.Exit(1)
	}

	logger.SetLevelString(cfg.LogLevel)
	logger.SetRotationConfig(logger.RotationConfig{
		MaxSizeMB:  cfg.LogMaxSizeMB,
		MaxBackups: cfg.LogMaxBackups,
		Compress:   cfg.LogCompress,
	})

	if *headlessFlag {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		err := startHeadless(ctx, os.Stdout, cfg)
		stop()
		if err != nil {
			fmt.Fprintf(os.Stderr, "Headless run failed: %v\n", err)
			os.Exit(1)
		}
		return
	}

	pipeline, err := orchestrator.NewPipeline(cfg)
	if err != nil {
		fmt.Printf("Failed to initialize pipeline: %v\n", err)
		os.Exit(1)
	}

	var opts []tui.Option
	if *configFlag {
		opts = append(opts, tui.WithInitialView(tui.ViewConnectionSetup))
	}

	if err := tui.RunTUI(cfg, pipeline, opts...); err != nil {
		fmt.Printf("TUI failed: %v\n", err)
		os.Exit(1)
	}
}
