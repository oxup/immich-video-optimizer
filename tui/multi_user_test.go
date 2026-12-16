package tui

import (
	"errors"
	"strings"
	"testing"

	tea "github.com/charmbracelet/bubbletea"

	"immich-video-optimizer/config"
	"immich-video-optimizer/orchestrator"
)

func TestMultiUserConfigurationAndDashboard(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cfg := &config.Config{URL: "https://example.test", APIKeys: []string{"first", "second"}, ConcurrentEncoders: 1}
	m := NewAppModel(cfg, nil)
	if m.state != ViewTestingConnection {
		t.Fatal("api_keys without api_key must be recognized as configured")
	}
	m.Update(orchestrator.PipelineStartMsg{Total: 2})
	m.Update(orchestrator.PipelineVideoStartMsg{WorkerID: 1, VideoID: "a", VideoName: "[User 1] a.mp4"})
	m.Update(orchestrator.PipelineVideoStartMsg{WorkerID: 2, VideoID: "b", VideoName: "[User 2] b.mp4"})
	view := m.viewDashboard()
	if !strings.Contains(view, "[User 1] a.mp4") || !strings.Contains(view, "[User 2] b.mp4") {
		t.Fatal("both users' concurrent encoders must be visible")
	}
	m.Update(orchestrator.PipelineDoneMsg{Err: errors.New("user 2 connection failed")})
	if m.state != ViewScanPrompt || !strings.Contains(m.scanError, "user 2 connection failed") {
		t.Fatal("pipeline errors must be shown instead of a successful summary")
	}
}

func TestConnectionFormAcceptsMultipleTokens(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cfg := config.DefaultConfig()
	p, err := orchestrator.NewPipeline(cfg)
	if err != nil {
		t.Fatal(err)
	}
	m := NewAppModel(cfg, p)
	m.urlInput.SetValue("https://example.test")
	m.tokenInput.SetValue(" first, second, first ")
	m.setupFocus = 2
	m.updateConnectionSetup(tea.KeyMsg{Type: tea.KeyEnter})
	if len(cfg.Tokens()) != 2 || cfg.APIKey != "" || m.state != ViewTestingConnection {
		t.Fatal("connection form did not preserve multiple deduplicated keys")
	}
}
