package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"immich-video-optimizer/config"
	"immich-video-optimizer/engine"
	"immich-video-optimizer/immich"
	"immich-video-optimizer/state"
)

func TestMultiUserConcurrentProcessingAndResume(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	var allowUpload atomic.Bool
	arrived := make(chan string, 2)
	bothDownloading := make(chan struct{})
	go func() {
		<-arrived
		<-arrived
		close(bothDownloading)
	}()
	var downloads sync.Map
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("x-api-key")
		if key != "key-a" && key != "key-b" {
			t.Errorf("unexpected credentials on %s", r.URL.Path)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		user := strings.TrimPrefix(key, "key-")
		original := "original-" + user
		switch {
		case r.URL.Path == "/api/users/me":
			_ = json.NewEncoder(w).Encode(immich.User{ID: user})
		case r.URL.Path == "/api/search/metadata":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"assets": map[string]interface{}{"items": []immich.Asset{
					{ID: original, Type: "VIDEO", OwnerID: user, OriginalFileName: original + ".mp4", Size: 1000},
					{ID: "shared", Type: "VIDEO", OwnerID: "partner", Size: 1000},
				}},
			})
		case strings.HasSuffix(r.URL.Path, "/original"):
			if r.URL.Path != "/api/assets/"+original+"/original" {
				t.Error("download crossed user boundaries")
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if _, loaded := downloads.LoadOrStore(key, true); !loaded {
				arrived <- key
			}
			select {
			case <-bothDownloading:
				_, _ = w.Write([]byte("original video"))
			case <-r.Context().Done():
			}
		case r.Method == http.MethodGet && r.URL.Path == "/api/assets/"+original:
			_ = json.NewEncoder(w).Encode(immich.Asset{ID: original, Type: "VIDEO", OwnerID: user, Visibility: "timeline"})
		case r.Method == http.MethodGet && r.URL.Path == "/api/albums":
			_, _ = w.Write([]byte("[]"))
		case r.Method == http.MethodPost && r.URL.Path == "/api/albums":
			_ = json.NewEncoder(w).Encode(immich.Album{ID: "album-" + user})
		case strings.HasPrefix(r.URL.Path, "/api/albums/"):
			if !strings.HasPrefix(r.URL.Path, "/api/albums/album-"+user) {
				t.Error("album crossed user boundaries")
			}
		case r.Method == http.MethodPost && r.URL.Path == "/api/assets":
			if !allowUpload.Load() {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(immich.Asset{ID: "replacement-" + user})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/assets":
			var payload struct {
				IDs []string `json:"ids"`
			}
			_ = json.NewDecoder(r.Body).Decode(&payload)
			if len(payload.IDs) != 1 || payload.IDs[0] != original || !allowUpload.Load() {
				t.Error("unsafe original deletion")
			}
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	tmp := t.TempDir()
	ffmpeg, exiftool := filepath.Join(tmp, "ffmpeg"), filepath.Join(tmp, "exiftool")
	script := `#!/bin/sh
for arg do last_arg="$arg"; done
case "$last_arg" in
  http*|*/orig_*) echo 'Video: h264, yuv420p, 1920x1080' >&2; exit 1 ;;
  *) printf 'small' > "$last_arg" ;;
esac
`
	if err := os.WriteFile(ffmpeg, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(exiftool, []byte("#!/bin/sh\nexit 0\n"), 0755); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{URL: server.URL, APIKeys: []string{"key-a", "key-b"}, ConcurrentEncoders: 1}
	p, err := NewPipelineWithBinaries(cfg, &engine.BinaryManager{FFmpegPath: ffmpeg, ExifToolPath: exiftool})
	if err != nil {
		t.Fatal(err)
	}
	p.tempDir = tmp
	for _, child := range p.accounts() {
		child.tempDir = tmp
		child.encoder = "libx265"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	scan, err := p.ScanVideosWithContext(ctx, "Disabled", 0)
	if err != nil || len(scan.Videos) != 2 || scan.SkippedNotOwned != 2 {
		t.Fatalf("multi-user scan: result=%+v err=%v", scan, err)
	}
	if scan.Videos[0].AccountID == scan.Videos[1].AccountID {
		t.Fatal("account routing was not attached to videos")
	}

	dryCh := make(chan interface{}, 20)
	p.RunDryRun(ctx, scan.Videos, dryCh)
	var dryDone int
	for event := range dryCh {
		if result, ok := event.(DryRunCompleteMsg); ok {
			dryDone++
			if result.Err != nil || len(result.ToProcess) != 2 {
				t.Fatalf("unexpected combined dry run: %+v", result)
			}
		}
	}
	if dryDone != 1 {
		t.Fatal("dry run must emit one combined completion")
	}
	p.UpdateConfig(cfg)
	for _, child := range p.accounts() {
		if child.DryRunAlbumID() == "" {
			t.Fatal("settings update lost per-user dry-run album")
		}
	}

	for _, success := range []bool{false, true} {
		allowUpload.Store(success)
		ch := make(chan interface{}, 100)
		p.Run(ctx, scan.Videos, ch)
		starts, dones, completed := 0, 0, 0
		workers := make(map[int]bool)
		for event := range ch {
			switch msg := event.(type) {
			case PipelineStartMsg:
				starts++
				if msg.Total != 2 {
					t.Fatal("combined start count is wrong")
				}
			case PipelineVideoStartMsg:
				workers[msg.WorkerID] = true
				if !strings.HasPrefix(msg.VideoName, "[User ") {
					t.Error("progress should identify its user")
				}
			case PipelineVideoCompleteMsg:
				completed++
				if (msg.Err == nil) != success {
					t.Fatalf("unexpected video result: %+v", msg)
				}
			case PipelineDoneMsg:
				dones++
				if msg.Err != nil || msg.Paused {
					t.Fatalf("unexpected completion: %+v", msg)
				}
			}
		}
		if starts != 1 || dones != 1 || completed != 2 || len(workers) != 2 {
			t.Fatalf("wrong merged event counts: starts=%d dones=%d completed=%d workers=%v", starts, dones, completed, workers)
		}
		sess, err := p.LoadSession()
		if err != nil {
			t.Fatal(err)
		}
		if !success {
			if sess == nil || sess.FailedCount() != 2 {
				t.Fatal("both users' failed videos must remain resumable")
			}
			for _, child := range p.accounts() {
				saved, err := state.LoadSession(child.accountID)
				if err != nil || saved == nil || len(saved.Videos) != 1 || saved.TrackingAlbumID == "" {
					t.Fatalf("account session is not isolated: %v", err)
				}
			}
		} else if sess != nil {
			t.Fatal("successful sessions should be cleared")
		}
	}
	if ctx.Err() != nil {
		t.Fatal("users did not run concurrently")
	}
	files, err := filepath.Glob(filepath.Join(tmp, "*_*.mp4"))
	if err != nil || len(files) != 0 {
		t.Fatalf("temporary videos were not cleaned: %v %v", files, err)
	}
}

func TestMultiUserRejectsDuplicateUsersAndUnknownRouting(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"id":"same-user"}`))
	}))
	defer server.Close()
	p, err := NewPipelineWithBinaries(&config.Config{URL: server.URL, APIKeys: []string{"first", "second"}}, &engine.BinaryManager{})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ValidateConnection(); err == nil || !strings.Contains(err.Error(), "same user") {
		t.Fatalf("expected duplicate-user failure, got %v", err)
	}
	for _, dry := range []bool{false, true} {
		ch := make(chan interface{}, 5)
		videos := []immich.Asset{{ID: "unknown"}}
		if dry {
			p.RunDryRun(context.Background(), videos, ch)
		} else {
			p.Run(context.Background(), videos, ch)
		}
		event := <-ch
		switch v := event.(type) {
		case PipelineDoneMsg:
			err = v.Err
		case DryRunCompleteMsg:
			err = v.Err
		default:
			t.Fatalf("unexpected failure event %T", event)
		}
		if err == nil || !strings.Contains(err.Error(), "no configured user") {
			t.Fatalf("expected routing failure for dry=%t, got %v", dry, err)
		}
	}
}

func TestAccountSessionScopeAndClear(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cfg := &config.Config{URL: "https://example.test", APIKeys: []string{"first", "second"}}
	p, err := NewPipelineWithBinaries(cfg, &engine.BinaryManager{})
	if err != nil {
		t.Fatal(err)
	}
	for i, child := range p.accounts() {
		sess := &state.Session{AccountID: child.accountID, TrackingAlbumID: fmt.Sprint(i), Videos: map[string]*state.VideoState{
			"same-id": {ID: "same-id", Status: state.StatusPending, AccountID: child.accountID, Visibility: "archive"},
		}}
		if err := state.SaveSession(sess); err != nil {
			t.Fatal(err)
		}
	}
	sess, err := p.LoadSession()
	if err != nil || sess == nil || sess.PendingCount() != 2 {
		t.Fatalf("merged resume state: %v", err)
	}
	if err := p.ClearSession(); err != nil {
		t.Fatal(err)
	}
	if sess, err := p.LoadSession(); err != nil || sess != nil {
		t.Fatal("clear must remove every configured user's session")
	}
}
