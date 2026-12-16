package immich

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestScanIncludesArchiveExplicitly(t *testing.T) {
	var searched []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/users/me" {
			_, _ = w.Write([]byte(`{"id":"owner"}`))
			return
		}
		var payload struct {
			Visibility string `json:"visibility"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		searched = append(searched, payload.Visibility)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"assets": map[string]interface{}{"items": []Asset{
				{ID: payload.Visibility, OwnerID: "owner", Type: "VIDEO", Visibility: payload.Visibility},
				{ID: "hidden", Type: "VIDEO", Visibility: "hidden"},
				{ID: "trash", Type: "VIDEO", Visibility: payload.Visibility, IsTrashed: true},
			}},
		})
	}))
	defer server.Close()
	client := newTestClient(server, "key")
	for _, include := range []bool{false, true} {
		searched = nil
		result, err := client.ScanVideosWithOptions(context.Background(), "Disabled", 0, ScanOptions{IncludeArchived: include})
		if err != nil {
			t.Fatal(err)
		}
		want := 1
		if include {
			want = 2
		}
		if len(searched) != want || len(result.Videos) != want || searched[0] != "timeline" {
			t.Fatalf("include=%t: wrong searches/assets: %v / %v", include, searched, result.Videos)
		}
		if include && (searched[1] != "archive" || result.Videos[1].Visibility != "archive") {
			t.Fatal("archive visibility was not preserved")
		}
	}
}

func TestSetAssetVisibilityVerifiesServerState(t *testing.T) {
	for _, returned := range []string{"archive", "timeline"} {
		t.Run(returned, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					var payload map[string]string
					if err := json.NewDecoder(r.Body).Decode(&payload); err != nil || payload["visibility"] != "archive" {
						t.Error("expected archive update")
					}
					w.WriteHeader(http.StatusOK)
					return
				}
				_ = json.NewEncoder(w).Encode(Asset{ID: "replacement", Visibility: returned})
			}))
			defer server.Close()
			err := newTestClient(server, "key").SetAssetVisibilityWithContext(context.Background(), "replacement", "archive")
			if (err == nil) != (returned == "archive") {
				t.Fatalf("unexpected verification result: %v", err)
			}
		})
	}
}
