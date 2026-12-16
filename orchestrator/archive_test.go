package orchestrator

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"immich-video-optimizer/immich"
)

func TestArchivedReplacementIsVerifiedBeforeDeletingOriginal(t *testing.T) {
	for _, outcome := range []string{"success", "update-fails", "verification-fails"} {
		t.Run(outcome, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			var uploadArchived, updated, verified, deletedOriginal, rolledBack bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/api/assets/original/original":
					_, _ = w.Write([]byte("source"))
				case r.Method == http.MethodGet && r.URL.Path == "/api/albums":
					_, _ = w.Write([]byte("[]"))
				case r.Method == http.MethodGet && r.URL.Path == "/api/assets/original":
					_ = json.NewEncoder(w).Encode(immich.Asset{ID: "original", Type: "VIDEO", Visibility: "archive"})
				case r.Method == http.MethodPost && r.URL.Path == "/api/albums":
					_, _ = w.Write([]byte(`{"id":"tracking"}`))
				case r.Method == http.MethodPost && r.URL.Path == "/api/assets":
					if err := r.ParseMultipartForm(1 << 20); err != nil {
						t.Error(err)
					}
					uploadArchived = r.FormValue("visibility") == "archive"
					_, _ = w.Write([]byte(`{"id":"replacement"}`))
				case r.Method == http.MethodPut && r.URL.Path == "/api/assets/replacement":
					updated = true
					if outcome == "update-fails" {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					w.WriteHeader(http.StatusOK)
				case r.Method == http.MethodGet && r.URL.Path == "/api/assets/replacement":
					verified = true
					visibility := "archive"
					if outcome == "verification-fails" {
						visibility = "timeline"
					}
					_ = json.NewEncoder(w).Encode(immich.Asset{ID: "replacement", Visibility: visibility})
				case r.Method == http.MethodDelete && r.URL.Path == "/api/assets":
					body, _ := io.ReadAll(r.Body)
					if strings.Contains(string(body), "original") {
						if !updated || !verified || !uploadArchived {
							t.Error("original deleted before archived replacement was verified")
						}
						deletedOriginal = true
					} else {
						rolledBack = true
					}
				default:
					w.WriteHeader(http.StatusOK)
				}
			}))
			defer server.Close()
			err := runMetadataTransferTestPipeline(newMetadataTransferTestPipeline(t, server))
			success := outcome == "success"
			if (err == nil) != success || deletedOriginal != success || rolledBack == success || !uploadArchived {
				t.Fatalf("unsafe archive replacement: err=%v deleted=%t rollback=%t uploadArchived=%t", err, deletedOriginal, rolledBack, uploadArchived)
			}
		})
	}
}

func TestArchiveUpdateRejectsUnsupportedVisibility(t *testing.T) {
	if err := immich.NewClient("https://example.test", "key").SetAssetVisibilityWithContext(context.Background(), "id", "locked"); err == nil {
		t.Fatal("unsupported visibility must fail before making a request")
	}
}
