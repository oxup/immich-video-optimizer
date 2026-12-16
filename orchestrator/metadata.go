package orchestrator

import (
	"context"
	"fmt"
	"strings"
	"time"

	"immich-video-optimizer/immich"
	"immich-video-optimizer/logger"
	"immich-video-optimizer/state"
)

// deleteTrackingAlbum removes the temporary tracking album. Deleting an album
// in Immich only removes the container, never the assets inside it.
func (p *Pipeline) deleteTrackingAlbum(albumID string) {
	client := p.Client()
	if albumID == "" || client == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.DeleteAlbumWithContext(ctx, albumID); err != nil {
		logger.Error("Failed to delete tracking album %s: %v", albumID, err)
	}
}

// finishSession deletes the tracking album and the resume state once every
// video in the session has been processed without failures.
func (p *Pipeline) finishSession(albumID string) {
	p.deleteTrackingAlbum(albumID)
	if err := state.ClearSession(p.scope()); err != nil {
		logger.Error("Failed to clear session: %v", err)
	}
}

func (p *Pipeline) rollbackAsset(assetID string) {
	client := p.Client()
	if assetID == "" || client == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.DeleteAssetWithContext(ctx, assetID); err != nil {
		logger.Error("Rollback failed for asset %s: %v", assetID, err)
	} else {
		logger.Info("Rollback: deleted orphaned asset %s", assetID)
	}
}

// transferAssetMetadata transfers album memberships, favorite flag, description, tags, and stack
// membership from the original asset to the newly uploaded replacement asset.
func (p *Pipeline) transferAssetMetadata(ctx context.Context, origAsset *immich.Asset, newAssetID string, origAlbums []immich.Album, isFavorite bool, trackingAlbumID string) error {
	client := p.Client()
	if client == nil {
		return fmt.Errorf("client unavailable")
	}
	if origAsset.Visibility == "archive" {
		if err := client.SetAssetVisibilityWithContext(ctx, newAssetID, "archive"); err != nil {
			logger.Error("Failed to preserve archived status for replacement %s: %v", newAssetID, err)
			return fmt.Errorf("failed to preserve archived status; original asset preserved: %w", err)
		}
	}
	var albumTransferErr error
	seenAlbums := make(map[string]bool)
	for _, alb := range origAlbums {
		if alb.ID == "" || alb.ID == trackingAlbumID || strings.HasPrefix(alb.AlbumName, "Immich-Optimizer-") || seenAlbums[alb.ID] {
			continue
		}
		seenAlbums[alb.ID] = true
		if err := client.AddAssetsToAlbumWithContext(ctx, alb.ID, []string{newAssetID}); err != nil {
			logger.Error("Failed to add new asset %s to original album %s (%s): %v", newAssetID, alb.AlbumName, alb.ID, err)
			albumTransferErr = err
			break
		}
	}

	// Transfer favorite status if original was favorited
	var favTransferErr error
	if albumTransferErr == nil && isFavorite {
		if err := client.SetAssetFavoriteWithContext(ctx, newAssetID, true); err != nil {
			logger.Error("Failed to transfer favorite status to new asset %s: %v", newAssetID, err)
			favTransferErr = err
		}
	}

	// Transfer description if original had one
	var descTransferErr error
	if albumTransferErr == nil && favTransferErr == nil && origAsset.Description != "" {
		if err := client.UpdateAssetDescriptionWithContext(ctx, newAssetID, origAsset.Description); err != nil {
			logger.Error("Failed to transfer description to new asset %s: %v", newAssetID, err)
			descTransferErr = err
		}
	}

	// Transfer tags
	var tagsTransferErr error
	if albumTransferErr == nil && favTransferErr == nil && descTransferErr == nil {
		for _, tag := range origAsset.Tags {
			if err := client.TagAssetWithContext(ctx, tag.ID, newAssetID); err != nil {
				tagsTransferErr = err
				break
			}
		}
	}

	// Transfer stack membership
	var stackTransferErr error
	if albumTransferErr == nil && favTransferErr == nil && descTransferErr == nil && tagsTransferErr == nil && origAsset.Stack != nil {
		stackTransferErr = client.CopyAssetStackWithContext(ctx, origAsset.ID, newAssetID)
		if stackTransferErr == nil && origAsset.Stack.PrimaryAssetID == origAsset.ID && origAsset.Stack.ID != "" {
			stackTransferErr = client.UpdateStackPrimaryAssetWithContext(ctx, origAsset.Stack.ID, newAssetID)
		}
	}

	if albumTransferErr != nil || favTransferErr != nil || descTransferErr != nil || tagsTransferErr != nil || stackTransferErr != nil {
		var failed []string
		if albumTransferErr != nil {
			failed = append(failed, "album membership")
		}
		if favTransferErr != nil {
			failed = append(failed, "favorite status")
		}
		if descTransferErr != nil {
			failed = append(failed, "description")
		}
		if tagsTransferErr != nil {
			failed = append(failed, "tags")
		}
		if stackTransferErr != nil {
			failed = append(failed, "stack membership")
		}
		errDesc := "failed to transfer asset metadata"
		if len(failed) == 1 {
			errDesc = "failed to transfer " + failed[0]
		}
		return fmt.Errorf("%s; original asset preserved", errDesc)
	}

	return nil
}
