package immich

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"immich-video-optimizer/config"
)

func TestScaledRateCutoff(t *testing.T) {
	for _, tc := range []struct {
		w, h int
		want float64
	}{
		{640, 360, 6.25},
		{854, 480, 7.41},
		{1280, 720, 13.61},
		{1920, 800, 19.96},
		{1920, 1080, 25},
		{1080, 1920, 25},
		{2560, 1440, 38.49},
		{3840, 2160, 70.71},
	} {
		a := Asset{ExifInfo: ExifInfo{
			ExifImageWidth: tc.w, ExifImageHeight: tc.h,
			FileSizeInByte: 50 << 20, Duration: json.RawMessage(`"PT2M"`),
		}}
		r := evaluateScaledRate(a, 25)
		if math.Abs(r.Cutoff-tc.want) > 0.02 || r.Rate != 25 {
			t.Errorf("%dx%d: got %+v, want rate 25 and cutoff about %.2f", tc.w, tc.h, r, tc.want)
		}
	}
}

func TestScanVideos_ScaledThreshold(t *testing.T) {
	asset := func(id string, mb int64, duration string, w, h int) Asset {
		return Asset{ID: id, Type: "VIDEO", Size: mb << 20, Duration: json.RawMessage(duration),
			ExifInfo: ExifInfo{ExifImageWidth: w, ExifImageHeight: h}}
	}
	timeline := []Asset{
		asset("small-eligible", 15, `60`, 1280, 720),
		asset("4k-below", 60, `60`, 3840, 2160),
		asset("full-hd-boundary", 25, `60`, 1080, 1920),
		asset("missing-size", 0, `60`, 1920, 1080),
		asset("missing-duration", 1, `null`, 1920, 1080),
	}
	archive := []Asset{asset("missing-dimensions", 1, `60`, 0, 1080)}
	var refreshRequests [][]string
	refreshStatus := http.StatusNoContent
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/users/me":
			_, _ = w.Write([]byte(`{"id":"owner"}`))
		case "/api/search/metadata":
			var body struct {
				Visibility string `json:"visibility"`
				WithExif   bool   `json:"withExif"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || !body.WithExif {
				t.Errorf("expected metadata search with EXIF: %+v, %v", body, err)
			}
			items := timeline
			if body.Visibility == "archive" {
				items = archive
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"assets": map[string]any{"items": items}})
		case "/api/assets/jobs":
			var body struct {
				AssetIDs []string `json:"assetIds"`
				Name     string   `json:"name"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || r.Method != http.MethodPost || body.Name != "refresh-metadata" {
				t.Errorf("unexpected refresh request: %s %+v %v", r.Method, body, err)
			}
			refreshRequests = append(refreshRequests, body.AssetIDs)
			w.WriteHeader(refreshStatus)
		default:
			t.Errorf("unexpected request during scan: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	c := newTestClient(server, "secret")
	opts := ScanOptions{IncludeArchived: true}

	r, err := c.ScanVideosWithOptions(context.Background(), config.ThresholdModeScaled, 25, opts)
	if err != nil {
		t.Fatal(err)
	}
	if r.SkippedBelowSize != 1 || r.ScaledNotEvaluated != 3 || len(r.Videos) != 5 {
		t.Fatalf("unexpected scaled scan counts: %+v", r)
	}
	for _, v := range r.Videos {
		wantUnknown := v.ID == "missing-size" || v.ID == "missing-duration" || v.ID == "missing-dimensions"
		if v.ID == "4k-below" || v.ScaledRate == nil || (v.ScaledRate.Cutoff == 0) != wantUnknown {
			t.Errorf("unexpected scaled result for %s: %+v", v.ID, v.ScaledRate)
		}
	}
	wantIDs := []string{"missing-size", "missing-duration", "missing-dimensions"}
	if len(refreshRequests) != 1 || !slices.Equal(refreshRequests[0], wantIDs) || r.MetadataRefreshRequested != 3 || r.MetadataRefreshError != "" {
		t.Errorf("unexpected metadata refresh: requests=%v result=%+v", refreshRequests, r)
	}

	refreshStatus = http.StatusForbidden
	r, err = c.ScanVideosWithOptions(context.Background(), config.ThresholdModeScaled, 25, opts)
	if err != nil {
		t.Fatalf("refresh failure must not fail the scan: %v", err)
	}
	if len(r.Videos) != 5 || r.MetadataRefreshRequested != 0 || r.MetadataRefreshError == "" {
		t.Errorf("unexpected result after failed refresh: %+v", r)
	}
	refreshRequests = nil

	r, err = c.ScanVideosWithOptions(context.Background(), config.ThresholdModeMBPerMin, 25, opts)
	if err != nil {
		t.Fatal(err)
	}
	if r.SkippedBelowSize != 4 || r.ScaledNotEvaluated != 0 || len(r.Videos) != 2 || r.Videos[0].ID != "4k-below" {
		t.Errorf("unexpected fixed scan results: %+v", r)
	}
	if len(refreshRequests) != 0 {
		t.Errorf("fixed mode must not request metadata refresh: %v", refreshRequests)
	}
}
