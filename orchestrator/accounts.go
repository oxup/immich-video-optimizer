package orchestrator

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"immich-video-optimizer/config"
	"immich-video-optimizer/engine"
	"immich-video-optimizer/immich"
	"immich-video-optimizer/state"
)

func (p *Pipeline) configureAccounts(cfg config.Config) {
	existing := make(map[string]*Pipeline)
	for _, child := range p.children {
		existing[child.accountID] = child
	}
	keys := cfg.Tokens()
	p.accountID = ""
	if len(cfg.APIKeys) > 0 && len(keys) == 1 {
		p.accountID = accountScope(cfg.URL, keys[0])
	}
	p.children = nil
	if len(keys) <= 1 {
		key := ""
		if len(keys) == 1 {
			key = keys[0]
		}
		p.client = immich.NewClient(cfg.URL, key)
		p.client.SetMaxRetries(cfg.MaxRetries)
		return
	}
	for _, key := range keys {
		childCfg := cfg
		childCfg.APIKeys = nil
		childCfg.APIKey = key
		client := immich.NewClient(cfg.URL, key)
		client.SetMaxRetries(cfg.MaxRetries)
		scope := accountScope(cfg.URL, key)
		if child := existing[scope]; child != nil {
			child.cfgMu.Lock()
			child.cfg = &childCfg
			client.SetCurrentUserID(child.client.CurrentUserID())
			child.client = client
			child.cfgMu.Unlock()
			p.children = append(p.children, child)
			continue
		}
		p.children = append(p.children, &Pipeline{
			cfg: &childCfg, client: client, binaries: p.binaries,
			encoder: p.encoder, tempDir: p.tempDir,
			accountID: scope,
		})
	}
}

func (p *Pipeline) scope() string {
	p.cfgMu.RLock()
	defer p.cfgMu.RUnlock()
	return p.accountID
}

func accountScope(url, key string) string {
	client := immich.NewClient(url, key)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(client.BaseURL()+"\x00"+key)))
}

func (p *Pipeline) accounts() []*Pipeline {
	if p == nil {
		return nil
	}
	p.cfgMu.RLock()
	defer p.cfgMu.RUnlock()
	return append([]*Pipeline(nil), p.children...)
}

func (p *Pipeline) assetTempPath(prefix, id string) string {
	if scope := p.scope(); scope != "" {
		id = scope + "_" + id
	}
	return filepath.Join(p.tempDir, prefix+"_"+id+".mp4")
}

// AssetLabel identifies a video's user and archived status without changing its filename.
func (p *Pipeline) AssetLabel(video immich.Asset) string {
	label := video.OriginalFileName
	for i, child := range p.accounts() {
		if video.AccountID == child.accountID {
			label = fmt.Sprintf("[User %d] %s", i+1, label)
			break
		}
	}
	if video.Visibility == "archive" {
		label += " [Archived]"
	}
	return label
}

// LoadSession combines account-scoped resume state without sharing albums or credentials.
func (p *Pipeline) LoadSession() (*state.Session, error) {
	if p == nil {
		return state.LoadSession()
	}
	children := p.accounts()
	if len(children) == 0 {
		scope := p.scope()
		sess, err := state.LoadSession(scope)
		if err == nil && sess != nil && sess.AccountID != scope {
			return nil, errors.New("saved session belongs to a different account")
		}
		return sess, err
	}
	var combined *state.Session
	for i, child := range children {
		sess, err := child.LoadSession()
		if err != nil {
			return nil, fmt.Errorf("user %d session: %w", i+1, err)
		}
		if sess == nil {
			continue
		}
		if combined == nil {
			combined = &state.Session{Date: sess.Date, Videos: make(map[string]*state.VideoState)}
		}
		if sess.Date.Before(combined.Date) {
			combined.Date = sess.Date
		}
		combined.TotalVideos += sess.TotalVideos
		combined.TotalSavedBytes += sess.TotalSavedBytes
		for id, video := range sess.Videos {
			copyVideo := *video
			copyVideo.AccountID = child.accountID
			combined.Videos[child.accountID+":"+id] = &copyVideo
		}
	}
	return combined, nil
}

func (p *Pipeline) ClearSession() error {
	if p == nil {
		return state.ClearSession()
	}
	children := p.accounts()
	if len(children) == 0 {
		if sess, err := p.LoadSession(); err == nil && sess != nil {
			p.deleteTrackingAlbum(sess.TrackingAlbumID)
		}
		return state.ClearSession(p.scope())
	}
	var errs []error
	for i, child := range children {
		if err := child.ClearSession(); err != nil {
			errs = append(errs, fmt.Errorf("user %d session: %w", i+1, err))
		}
	}
	return errors.Join(errs...)
}

func validateAccounts(ctx context.Context, children []*Pipeline) error {
	errs := make([]error, len(children))
	var wg sync.WaitGroup
	for i, child := range children {
		wg.Add(1)
		go func(i int, child *Pipeline) {
			defer wg.Done()
			checkCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
			defer cancel()
			if _, err := child.Client().GetMyUserWithContext(checkCtx); err != nil {
				errs[i] = fmt.Errorf("user %d connection: %w", i+1, err)
			}
		}(i, child)
	}
	wg.Wait()
	seen := make(map[string]bool)
	for i, child := range children {
		if errs[i] != nil {
			continue
		}
		id := child.Client().CurrentUserID()
		if seen[id] {
			errs[i] = fmt.Errorf("user %d: multiple API keys belong to the same user; configure one key per user", i+1)
		}
		seen[id] = true
	}
	return errors.Join(errs...)
}

func (p *Pipeline) scanAccounts(ctx context.Context, children []*Pipeline, mode string, threshold float64) (*immich.QueryResult, error) {
	if err := validateAccounts(ctx, children); err != nil {
		return nil, err
	}
	results := make([]*immich.QueryResult, len(children))
	errs := make([]error, len(children))
	var wg sync.WaitGroup
	for i, child := range children {
		wg.Add(1)
		go func(i int, child *Pipeline) {
			defer wg.Done()
			results[i], errs[i] = child.ScanVideosWithContext(ctx, mode, threshold)
			if errs[i] != nil {
				errs[i] = fmt.Errorf("user %d scan: %w", i+1, errs[i])
			}
		}(i, child)
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	combined := &immich.QueryResult{}
	for _, r := range results {
		combined.Videos = append(combined.Videos, r.Videos...)
		combined.TotalAssetsScanned += r.TotalAssetsScanned
		combined.SkippedNonVideo += r.SkippedNonVideo
		combined.SkippedAlreadyOptimized += r.SkippedAlreadyOptimized
		combined.SkippedExternal += r.SkippedExternal
		combined.SkippedDateFilter += r.SkippedDateFilter
		combined.SkippedNotOwned += r.SkippedNotOwned
		combined.SkippedBelowSize += r.SkippedBelowSize
		combined.ScaledNotEvaluated += r.ScaledNotEvaluated
		combined.MetadataRefreshRequested += r.MetadataRefreshRequested
		if r.MetadataRefreshError != "" && combined.MetadataRefreshError == "" {
			combined.MetadataRefreshError = r.MetadataRefreshError
		}
	}
	return combined, nil
}

func (p *Pipeline) runAccountJobs(ctx context.Context, children []*Pipeline, videos []immich.Asset, ch chan<- interface{}, dryRun bool) {
	fail := func(err error) {
		if dryRun {
			emitOnContext(ctx, ch, DryRunCompleteMsg{Err: err})
		} else {
			emitOnContext(ctx, ch, PipelineDoneMsg{Err: err})
		}
	}
	p.runMu.Lock()
	if p.isRunning {
		p.runMu.Unlock()
		fail(errors.New("pipeline already running"))
		return
	}
	p.isRunning = true
	p.runMu.Unlock()
	defer func() {
		p.runMu.Lock()
		p.isRunning = false
		p.runMu.Unlock()
	}()

	groups := make(map[string][]immich.Asset)
	for _, child := range children {
		groups[child.accountID] = nil
	}
	for _, video := range videos {
		if _, ok := groups[video.AccountID]; !ok {
			fail(fmt.Errorf("video %s has no configured user; rescan the library", video.ID))
			return
		}
		groups[video.AccountID] = append(groups[video.AccountID], video)
	}
	if err := validateAccounts(ctx, children); err != nil {
		fail(err)
		return
	}
	if !dryRun {
		emitOnContext(ctx, ch, PipelineStartMsg{Total: len(videos)})
	}
	type accountEvent struct {
		index int
		msg   interface{}
	}
	events := make(chan accountEvent, 200)
	var wg sync.WaitGroup
	for i, child := range children {
		selected := groups[child.accountID]
		if len(selected) == 0 {
			continue
		}
		wg.Add(1)
		go func(i int, child *Pipeline, selected []immich.Asset) {
			defer wg.Done()
			out := make(chan interface{}, 100)
			go func() {
				if dryRun {
					child.RunDryRun(ctx, selected, out)
				} else {
					child.Run(ctx, selected, out)
				}
			}()
			for msg := range out {
				events <- accountEvent{i, msg}
			}
		}(i, child, selected)
	}
	go func() {
		wg.Wait()
		close(events)
	}()
	done := PipelineDoneMsg{}
	dry := DryRunCompleteMsg{VideoDetails: make(map[string]engine.ProbeDetails)}
	probed := 0
	workersPerUser := p.Config().EncoderWorkers()
	var errs []error
	for event := range events {
		msg := event.msg
		offset := event.index * workersPerUser
		label := func(name string) string {
			if name == "" {
				return ""
			}
			return fmt.Sprintf("[User %d] %s", event.index+1, name)
		}
		switch v := msg.(type) {
		case PipelineStartMsg:
			continue
		case PipelineDoneMsg:
			done.TotalSavedBytes += v.TotalSavedBytes
			done.Paused = done.Paused || v.Paused
			if v.Err != nil {
				errs = append(errs, fmt.Errorf("user %d: %w", event.index+1, v.Err))
			}
			continue
		case DryRunCompleteMsg:
			if v.Err != nil {
				errs = append(errs, fmt.Errorf("user %d: %w", event.index+1, v.Err))
			}
			dry.ToProcess = append(dry.ToProcess, v.ToProcess...)
			dry.HEVCSkipped = append(dry.HEVCSkipped, v.HEVCSkipped...)
			dry.ProbeFailed = append(dry.ProbeFailed, v.ProbeFailed...)
			for id, details := range v.VideoDetails {
				dry.VideoDetails[id] = details
			}
			if v.DryRunAlbumID != "" {
				dry.DryRunAlbumName = "Separate dry-run albums for each user"
			}
			continue
		case DryRunVideoMsg:
			probed++
			v.Probed, v.Total = probed, len(videos)
			v.VideoName = label(v.VideoName)
			msg = v
		case PipelineVideoStartMsg:
			v.WorkerID += offset
			v.VideoName = label(v.VideoName)
			msg = v
		case PipelineStageMsg:
			if v.Stage == "idle" && v.WorkerID == 0 {
				continue
			}
			if v.WorkerID > 0 {
				v.WorkerID += offset
			}
			if v.Stage == "download-idle" && v.VideoName == "" {
				for _, video := range groups[children[event.index].accountID] {
					if video.ID == v.VideoID {
						v.VideoName = video.OriginalFileName
						break
					}
				}
			}
			v.VideoName = label(v.VideoName)
			msg = v
		case PipelineProgressMsg:
			v.WorkerID += offset
			msg = v
		case PipelineFallbackMsg:
			v.WorkerID += offset
			v.VideoName = label(v.VideoName)
			msg = v
		case PipelineVideoCompleteMsg:
			if v.WorkerID > 0 {
				v.WorkerID += offset
			}
			v.VideoName = label(v.VideoName)
			msg = v
		}
		emitOnContext(ctx, ch, msg)
	}
	if dryRun {
		if ctx.Err() == nil {
			dry.Err = errors.Join(errs...)
			emitOnContext(ctx, ch, dry)
		}
	} else {
		emitOnContext(ctx, ch, PipelineStageMsg{Stage: "idle"})
		done.Err = errors.Join(errs...)
		done.Paused = done.Paused || ctx.Err() != nil
		emitOnContext(ctx, ch, done)
	}
}
