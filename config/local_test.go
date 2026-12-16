package config

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestLocalConfigPrecedenceAndSaveDestination(t *testing.T) {
	root := t.TempDir()
	cwd, bin, home := filepath.Join(root, "project"), filepath.Join(root, "bin"), filepath.Join(root, "home")
	for _, dir := range []string{cwd, bin, filepath.Join(home, ".config", "immich-video-optimizer")} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
	}
	oldCWD, oldExe, oldHome := workingDir, executablePath, userHomeDir
	workingDir = func() (string, error) { return cwd, nil }
	executablePath = func() (string, error) { return filepath.Join(bin, "optimizer"), nil }
	userHomeDir = func() (string, error) { return home, nil }
	t.Cleanup(func() { workingDir, executablePath, userHomeDir = oldCWD, oldExe, oldHome })
	paths := []string{
		filepath.Join(cwd, "config.yaml"),
		filepath.Join(bin, "config.yaml"),
		filepath.Join(home, ".config", "immich-video-optimizer", "config.yaml"),
	}
	for _, path := range paths {
		if err := os.WriteFile(path, []byte("url: https://example.test\napi_keys: [first, second]\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	before, err := os.Stat(cwd)
	if err != nil {
		t.Fatal(err)
	}
	for i, path := range paths {
		cfg, err := LoadRequiredConfig()
		if err != nil {
			t.Fatal(err)
		}
		if cfg.sourcePath != path || !reflect.DeepEqual(cfg.Tokens(), []string{"first", "second"}) || !cfg.IncludeArchived {
			t.Fatalf("unexpected config precedence/defaults at step %d", i)
		}
		cfg.Preset = "Slow"
		if err := SaveConfig(cfg); err != nil {
			t.Fatal(err)
		}
		// Once loaded, saves stay at that location, even if a higher-priority file appears.
		if i == 1 {
			if err := os.WriteFile(paths[0], []byte("invalid: ["), 0600); err != nil {
				t.Fatal(err)
			}
			if err := SaveConfig(cfg); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadConfig(); err == nil {
				t.Fatal("invalid local config must fail instead of falling back")
			}
			if err := os.Remove(paths[0]); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := LoadRequiredConfig(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected a missing-file error in required mode, got %v", err)
	}
	after, err := os.Stat(cwd)
	if err != nil || after.Mode().Perm() != before.Mode().Perm() {
		t.Fatal("saving local config changed project directory permissions")
	}
}

func TestTokens(t *testing.T) {
	cfg := &Config{APIKey: "legacy", APIKeys: []string{" first ", "", "first", "second"}}
	if !reflect.DeepEqual(cfg.Tokens(), []string{"first", "second"}) {
		t.Fatal("api_keys should be trimmed, deduplicated and override api_key")
	}
	cfg.APIKeys = nil
	if !reflect.DeepEqual(cfg.Tokens(), []string{"legacy"}) {
		t.Fatal("legacy single API key should remain supported")
	}
}
