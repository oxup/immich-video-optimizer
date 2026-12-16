package immich

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"time"

	"immich-video-optimizer/config"
	"immich-video-optimizer/logger"
)

// ScanVideos returns videos filtered by threshold and mode along with bulk stats on excluded assets.
func (c *Client) ScanVideos(mode string, threshold float64, excludeOptimized ...bool) (*QueryResult, error) {
	return c.ScanVideosWithContext(context.Background(), mode, threshold, excludeOptimized...)
}

// ScanVideosWithContext returns videos filtered by threshold and mode, supporting context cancellation.
func (c *Client) ScanVideosWithContext(ctx context.Context, mode string, threshold float64, excludeOptimized ...bool) (*QueryResult, error) {
	isExclude := false
	if len(excludeOptimized) > 0 {
		isExclude = excludeOptimized[0]
	}
	return c.ScanVideosWithOptions(ctx, mode, threshold, ScanOptions{ExcludeOptimized: isExclude})
}

// ScanVideosWithOptions returns videos filtered by threshold, mode, exclude tag, and date constraints
func (c *Client) ScanVideosWithOptions(ctx context.Context, mode string, threshold float64, opts ScanOptions) (*QueryResult, error) {
	mode = config.NormalizeThresholdMode(mode)
	if mode == config.ThresholdModeScaled && (math.IsNaN(threshold) || math.IsInf(threshold, 0) || threshold < 0) {
		return nil, errors.New("scaled threshold must be a finite, non-negative number")
	}
	result, err := c.scanVideosByVisibility(ctx, mode, threshold, opts, "timeline")
	if err != nil {
		return nil, err
	}
	if opts.IncludeArchived {
		if err := c.mergeArchived(ctx, mode, threshold, opts, result); err != nil {
			return nil, err
		}
	}
	if mode == config.ThresholdModeScaled {
		c.requestMissingMetadataRefresh(ctx, result)
	}
	return result, nil
}

// requestMissingMetadataRefresh asks Immich to re-extract metadata for candidates the
// scaled filter could not evaluate. Jobs run in the background; a later scan picks up the values.
func (c *Client) requestMissingMetadataRefresh(ctx context.Context, result *QueryResult) {
	var ids []string
	for _, v := range result.Videos {
		if v.ScaledRate != nil && v.ScaledRate.Cutoff == 0 {
			ids = append(ids, v.ID)
		}
	}
	if len(ids) == 0 {
		return
	}
	if err := c.RefreshMetadataWithContext(ctx, ids); err != nil {
		result.MetadataRefreshError = err.Error()
		logger.Error("Failed to request metadata refresh for %d assets: %v", len(ids), err)
		return
	}
	result.MetadataRefreshRequested = len(ids)
	logger.Info("Requested Immich metadata refresh for %d assets with missing metadata", len(ids))
}

const metadataRefreshBatchSize = 500

// RefreshMetadataWithContext queues Immich "refresh-metadata" jobs for the given assets.
// It returns once Immich accepts the request and does not wait for the jobs to finish.
func (c *Client) RefreshMetadataWithContext(ctx context.Context, assetIDs []string) error {
	for start := 0; start < len(assetIDs); start += metadataRefreshBatchSize {
		end := min(start+metadataRefreshBatchSize, len(assetIDs))
		body, err := json.Marshal(map[string]interface{}{
			"assetIds": assetIDs[start:end],
			"name":     "refresh-metadata",
		})
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/assets/jobs", bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.doRequest(req)
		if err != nil {
			return err
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	return nil
}

func (c *Client) mergeArchived(ctx context.Context, mode string, threshold float64, opts ScanOptions, result *QueryResult) error {
	archived, err := c.scanVideosByVisibility(ctx, mode, threshold, opts, "archive")
	if err != nil {
		return fmt.Errorf("scan archived videos: %w", err)
	}
	seen := make(map[string]bool)
	for _, video := range result.Videos {
		seen[video.ID] = true
	}
	for _, video := range archived.Videos {
		if !seen[video.ID] {
			result.Videos = append(result.Videos, video)
			seen[video.ID] = true
		}
	}
	result.TotalAssetsScanned += archived.TotalAssetsScanned
	result.SkippedNonVideo += archived.SkippedNonVideo
	result.SkippedNotOwned += archived.SkippedNotOwned
	result.SkippedExternal += archived.SkippedExternal
	result.SkippedAlreadyOptimized += archived.SkippedAlreadyOptimized
	result.SkippedDateFilter += archived.SkippedDateFilter
	result.SkippedBelowSize += archived.SkippedBelowSize
	result.ScaledNotEvaluated += archived.ScaledNotEvaluated
	return nil
}

func (c *Client) scanVideosByVisibility(ctx context.Context, mode string, threshold float64, opts ScanOptions, visibility string) (*QueryResult, error) {
	if c == nil {
		return nil, errors.New("immich client is nil")
	}
	res := &QueryResult{}
	page := 1
	size := 1000

	isExclude := opts.ExcludeOptimized

	var tAfter, tBeforeEnd time.Time
	if opts.DateAfter != "" {
		if t, err := time.ParseInLocation("2006-01-02", opts.DateAfter, time.Local); err == nil {
			tAfter = t
		}
	}
	if opts.DateBefore != "" {
		if t, err := time.ParseInLocation("2006-01-02", opts.DateBefore, time.Local); err == nil {
			tBeforeEnd = t.Add(24*time.Hour - time.Nanosecond)
		}
	}

	var taggedIDs map[string]bool
	if isExclude {
		ids, err := c.GetOptimizerTaggedAssetIDs(ctx)
		if err == nil {
			taggedIDs = ids
		} else {
			logger.Debug("Could not fetch tags for exclusion: %v", err)
		}
	}

	currentUserID := c.CurrentUserID()
	if currentUserID == "" {
		if me, err := c.GetMyUserWithContext(ctx); err == nil && me != nil {
			currentUserID = me.ID
		} else {
			logger.Debug("Could not fetch current user for ownership check: %v", err)
		}
	}

	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		payload := map[string]interface{}{
			"type":       "VIDEO",
			"page":       page,
			"size":       size,
			"withExif":   true,
			"visibility": visibility,
		}
		if !tAfter.IsZero() {
			payload["takenAfter"] = tAfter.Format(time.RFC3339)
		}
		if !tBeforeEnd.IsZero() {
			payload["takenBefore"] = tBeforeEnd.Format(time.RFC3339)
		}
		body, _ := json.Marshal(payload)

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/search/metadata", bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")

		resp, err := c.doRequest(req)
		if err != nil {
			return nil, err
		}

		var searchResp struct {
			Assets struct {
				Items []Asset `json:"items"`
			} `json:"assets"`
		}

		if err := json.NewDecoder(resp.Body).Decode(&searchResp); err != nil {
			resp.Body.Close()
			return nil, fmt.Errorf("failed to decode response: %w", err)
		}
		resp.Body.Close()

		if len(searchResp.Assets.Items) == 0 {
			break
		}

		res.TotalAssetsScanned += len(searchResp.Assets.Items)

		for _, a := range searchResp.Assets.Items {
			if a.Visibility != "" && a.Visibility != visibility {
				continue
			}
			if a.Type != "VIDEO" {
				res.SkippedNonVideo++
				continue
			}

			if a.IsNotOwnedBy(currentUserID) {
				res.SkippedNotOwned++
				continue
			}

			if a.IsExternalLibrary() {
				res.SkippedExternal++
				continue
			}
			if a.IsTrashed || a.IsLivePhoto() {
				continue
			}

			if isExclude && ((taggedIDs != nil && taggedIDs[a.ID]) || a.HasTag("immich-optimizer")) {
				res.SkippedAlreadyOptimized++
				continue
			}

			if !tAfter.IsZero() || !tBeforeEnd.IsZero() {
				dateStr := a.FileCreatedAt
				if dateStr != "" {
					var parsedTime time.Time
					var parseErr error
					parsedTime, parseErr = time.Parse(time.RFC3339Nano, dateStr)
					if parseErr != nil {
						parsedTime, parseErr = time.Parse(time.RFC3339, dateStr)
					}
					if parseErr == nil {
						parsedTime = parsedTime.In(time.Local)
						if !tAfter.IsZero() && parsedTime.Before(tAfter) {
							res.SkippedDateFilter++
							continue
						}
						if !tBeforeEnd.IsZero() && parsedTime.After(tBeforeEnd) {
							res.SkippedDateFilter++
							continue
						}
					}
				}
			}

			var skipBelow bool
			switch mode {
			case config.ThresholdModeDisabled:
				skipBelow = false
			case config.ThresholdModeTotalMB:
				if threshold > 0 && float64(a.GetSize())/(1024*1024) < threshold {
					skipBelow = true
				}
			case config.ThresholdModeScaled:
				if threshold > 0 {
					evaluation := evaluateScaledRate(a, threshold)
					a.ScaledRate = &evaluation
					if evaluation.Cutoff == 0 {
						res.ScaledNotEvaluated++
					} else {
						skipBelow = evaluation.Rate < evaluation.Cutoff
					}
				}
			default: // MB/min
				if threshold > 0 && a.MBPerMin() < threshold {
					skipBelow = true
				}
			}

			if skipBelow {
				res.SkippedBelowSize++
			} else {
				res.Videos = append(res.Videos, a)
			}
		}

		if len(searchResp.Assets.Items) < size {
			break
		}
		page++
	}

	return res, nil
}

// QueryVideoAssets returns video assets that exceed the given size threshold in bytes (legacy helper).
func (c *Client) QueryVideoAssets(sizeThresholdBytes int64) ([]Asset, error) {
	res, err := c.ScanVideosWithOptions(context.Background(), "total mb", float64(sizeThresholdBytes)/(1024*1024), ScanOptions{})
	if err != nil {
		return nil, err
	}
	return res.Videos, nil
}
