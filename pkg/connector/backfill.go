package connector

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/beeper/chatgpt-dots/pkg/chatgpt"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const (
	historyPageLimit       = 32
	maxCachedHistoryPages  = 256
	maxCachedMessages      = 2048
	historyDiscoveryChunk  = 16
	historyDiscoveryDelay  = 150 * time.Millisecond
	historyCachedBatchWait = 200 * time.Millisecond
	historyRemoteBatchWait = time.Second
	maxEmptyBackwardPages  = 10
	backfillConcurrency    = 4
	minBackfillAPIWait     = 10 * time.Second
)

type roomHistoryCache struct {
	lastBefore string
	nextAfter  string
	pages      [][]chatgpt.Message
}

type forwardHistoryStep struct {
	mu        sync.Mutex
	called    bool
	usedCache bool
	completed bool
	err       error
}

type backfilledTaskItem struct {
	id         networkid.MessageID
	threadRoot networkid.MessageID
}

type backfilledThread struct {
	id    string
	turns []chatgpt.TaskTurn
}

type backfilledBatchMeta struct {
	messages  []*bridgev2.BackfillMessage
	taskItems []backfilledTaskItem
	unsettled []string
}

var _ bridgev2.BackfillingNetworkAPI = (*Client)(nil)

func (c *Client) backfillEnabled() bool {
	return c.connector != nil && c.connector.bridge != nil && c.connector.bridge.Config.Backfill.Enabled
}

func (c *Client) forwardBackfillEnabled() bool {
	if !c.backfillEnabled() {
		return false
	}
	cfg := c.connector.bridge.Config.Backfill
	return cfg.MaxInitialMessages > 0 && cfg.MaxCatchupMessages > 0
}

func (c *Client) hasPendingForwardHistory() bool {
	if !c.forwardBackfillEnabled() {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, state := range c.meta.Rooms {
		if state.HistoryForward && !state.HistoryDone {
			return true
		}
	}
	return false
}

func (c *Client) ensureExistingRoomBackfill(ctx context.Context) {
	if !c.backfillEnabled() {
		return
	}
	forwardEnabled := c.forwardBackfillEnabled()
	c.mu.RLock()
	rooms := make([]*RoomState, 0, len(c.meta.Rooms))
	for _, state := range c.meta.Rooms {
		if !(forwardEnabled && state.HistoryForward && !state.HistoryDone) {
			rooms = append(rooms, state)
		}
	}
	c.mu.RUnlock()
	woke := false
	for _, state := range rooms {
		portal, err := c.connector.bridge.GetExistingPortalByKey(ctx, c.key(state))
		if err != nil || portal == nil || portal.MXID == "" {
			continue
		}
		if err = c.connector.bridge.DB.BackfillTask.EnsureExists(ctx, portal.PortalKey, c.login.ID); err != nil {
			c.login.Log.Warn().Err(err).Object("portal_key", portal.PortalKey).Msg("Could not ensure backfill task for existing Dot room")
			continue
		}
		c.resumeInterruptedBackfill(ctx, portal.PortalKey)
		woke = true
	}
	if woke {
		c.connector.bridge.WakeupBackfillQueue()
	}
}

func (c *Client) resumeInterruptedBackfill(ctx context.Context, key networkid.PortalKey) {
	task, err := c.connector.bridge.DB.BackfillTask.GetNextForPortal(ctx, key, true)
	if err != nil || task == nil || task.UserLoginID != c.login.ID || task.IsDone || task.QueueDone {
		return
	}
	cutoff := c.connector.startedAt
	c.mu.RLock()
	if c.connectedAt.After(cutoff) {
		cutoff = c.connectedAt
	}
	c.mu.RUnlock()
	if !task.DispatchedAt.IsZero() && task.DispatchedAt.Before(cutoff) && task.CompletedAt.IsZero() {
		task.NextDispatchMinTS = time.Now()
		if err = c.connector.bridge.DB.BackfillTask.Update(ctx, task); err != nil {
			c.login.Log.Warn().Err(err).Object("portal_key", key).Msg("Could not resume interrupted backfill task")
		}
	}
}

func (c *Client) waitForBackfillAPI(ctx context.Context) {
	waitDur := max(c.connector.bridge.Config.SendReconnectWait, minBackfillAPIWait)
	waitCtx, cancel := context.WithTimeout(ctx, waitDur)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		c.mu.RLock()
		api, run := c.api, c.runContext
		c.mu.RUnlock()
		if api != nil || (run != nil && run.Err() != nil) || !c.IsLoggedIn() {
			return
		}
		select {
		case <-waitCtx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Client) advanceForwardHistory(ctx context.Context, api *chatgpt.Client) (time.Duration, error) {
	if !c.forwardBackfillEnabled() {
		return 0, nil
	}
	c.mu.RLock()
	rooms := make([]*RoomState, 0, len(c.meta.Rooms))
	for _, state := range c.meta.Rooms {
		if state.HistoryForward && !state.HistoryDone {
			rooms = append(rooms, state)
		}
	}
	c.mu.RUnlock()
	for _, state := range rooms {
		c.mu.RLock()
		oldestID := state.HistoryOldestID
		c.mu.RUnlock()
		if oldestID == "" {
			done, err := c.discoverHistoryChunk(ctx, api, state)
			if err != nil {
				return 0, err
			}
			if !done {
				return historyDiscoveryDelay, nil
			}
			c.mu.RLock()
			historyDone := state.HistoryDone
			c.mu.RUnlock()
			if historyDone {
				continue
			}
		}
		portal, err := c.connector.bridge.GetPortalByKey(ctx, c.key(state))
		if err != nil {
			return 0, err
		}
		if portal.MXID == "" {
			if err = portal.CreateMatrixRoom(ctx, c.login, c.chatInfo(state)); err != nil {
				return 0, err
			}
			return historyCachedBatchWait, nil
		}
		usedCache, err := c.runForwardHistoryBatch(ctx, state)
		if err != nil {
			return 0, err
		}
		if usedCache {
			return historyCachedBatchWait, nil
		}
		return historyRemoteBatchWait, nil
	}
	return 0, nil
}

func (c *Client) discoverHistoryChunk(ctx context.Context, api *chatgpt.Client, state *RoomState) (bool, error) {
	room := state.Profile.Room
	c.mu.RLock()
	before := state.HistoryScanBefore
	c.mu.RUnlock()
	chunkStart := before
	seen := make(map[string]bool)
	var chunkPages [][]chatgpt.Message
	advanced := false
	saveBefore := func(cursor string) error {
		c.mu.Lock()
		old := state.HistoryScanBefore
		state.HistoryScanBefore = cursor
		err := c.login.Save(ctx)
		if err != nil {
			state.HistoryScanBefore = old
		}
		c.mu.Unlock()
		return err
	}
	commitChunk := func(endBefore string) {
		if len(chunkPages) > 0 {
			c.appendHistoryPages(room, chunkStart, chunkPages, endBefore)
		}
	}
	for i := 0; i < historyDiscoveryChunk; i++ {
		if seen[before] {
			return false, errors.New("provider backward pagination repeated during history discovery")
		}
		seen[before] = true
		page, err := api.MessagesBefore(ctx, room, before, historyPageLimit)
		if err != nil {
			if advanced && saveBefore(before) == nil {
				commitChunk(before)
			}
			return false, err
		}
		sort.SliceStable(page.Items, func(a, b int) bool { return page.Items[a].Created.Before(page.Items[b].Created) })
		c.recordPickerAnswers(room, state, page.Items)
		if len(page.Items) > 0 {
			c.rememberMessages(room, page.Items)
			chunkPages = append(chunkPages, slices.Clone(page.Items))
		}
		reachedStart := len(page.Items) < historyPageLimit && page.Prev == ""
		if reachedStart {
			oldestSeen := before
			if id, ok := oldestValidItemID(page.Items); ok {
				oldestSeen = id
			}
			oldestID, err := c.findOldestBridgeableID(ctx, api, state, chunkPages, oldestSeen)
			if err != nil {
				return false, err
			}
			if oldestID == "" {
				portal, err := c.connector.bridge.GetPortalByKey(ctx, c.key(state))
				if err != nil {
					return false, err
				}
				if portal.MXID == "" {
					if err = portal.CreateMatrixRoom(ctx, c.login, c.chatInfo(state)); err != nil {
						return false, err
					}
				}
				c.mu.Lock()
				oldScan := state.HistoryScanBefore
				oldDone := state.HistoryDone
				oldSynced := c.meta.ConfirmationsSynced
				oldVersion := c.meta.ConfirmationVersion
				oldRescan := c.meta.Rescan
				state.HistoryScanBefore = ""
				state.HistoryDone = true
				c.meta.ConfirmationsSynced = true
				c.meta.ConfirmationVersion = confirmationRenderingVersion
				c.meta.Rescan = false
				err = c.login.Save(ctx)
				if err != nil {
					state.HistoryScanBefore = oldScan
					state.HistoryDone = oldDone
					c.meta.ConfirmationsSynced = oldSynced
					c.meta.ConfirmationVersion = oldVersion
					c.meta.Rescan = oldRescan
				}
				c.mu.Unlock()
				if err != nil {
					return false, err
				}
				c.clearHistoryCache(room)
				return true, nil
			}
			c.mu.Lock()
			oldOldest := state.HistoryOldestID
			oldScan := state.HistoryScanBefore
			state.HistoryOldestID = oldestID
			state.HistoryScanBefore = ""
			err = c.login.Save(ctx)
			if err != nil {
				state.HistoryOldestID = oldOldest
				state.HistoryScanBefore = oldScan
			}
			c.mu.Unlock()
			if err != nil {
				return false, err
			}
			commitChunk(oldestSeen)
			return true, nil
		}
		nextBefore, ok := backwardPageCursor(page)
		if !ok || nextBefore == before {
			if advanced && saveBefore(before) == nil {
				commitChunk(before)
			}
			return false, errors.New("provider backward pagination did not advance during history discovery")
		}
		before = nextBefore
		advanced = true
		if i+1 < historyDiscoveryChunk && !wait(ctx, historyDiscoveryDelay) {
			if advanced && saveBefore(before) == nil {
				commitChunk(before)
			}
			return false, ctx.Err()
		}
	}
	if err := saveBefore(before); err != nil {
		return false, err
	}
	commitChunk(before)
	return false, nil
}

func (c *Client) findOldestBridgeableID(ctx context.Context, api *chatgpt.Client, state *RoomState, pendingPages [][]chatgpt.Message, oldestSeen string) (string, error) {
	for i := len(pendingPages) - 1; i >= 0; i-- {
		for _, m := range pendingPages[i] {
			if isBridgeableHistoryMessage(state, m) {
				return m.ID, nil
			}
		}
	}
	room := state.Profile.Room
	c.historyMu.Lock()
	var pages [][]chatgpt.Message
	if cache := c.historyCache[room]; cache != nil {
		pages = slices.Clone(cache.pages)
	}
	c.historyMu.Unlock()
	for i := len(pages) - 1; i >= 0; i-- {
		for _, m := range pages[i] {
			if isBridgeableHistoryMessage(state, m) {
				return m.ID, nil
			}
		}
	}
	if oldestSeen != "" {
		m, err := api.Message(ctx, room, oldestSeen)
		if err != nil && !isNotFoundError(err) {
			return "", err
		}
		if err == nil && m != nil && isBridgeableHistoryMessage(state, *m) {
			return m.ID, nil
		}
	}
	after := oldestSeen
	seen := make(map[string]bool)
	for after != "" {
		if seen[after] {
			return "", errors.New("provider forward pagination repeated while finding oldest message")
		}
		seen[after] = true
		page, err := api.Messages(ctx, room, after)
		if err != nil {
			return "", err
		}
		sort.SliceStable(page.Items, func(a, b int) bool { return page.Items[a].Created.Before(page.Items[b].Created) })
		for _, m := range page.Items {
			if isBridgeableHistoryMessage(state, m) {
				return m.ID, nil
			}
		}
		if page.Next != "" {
			after = page.Next
			continue
		}
		if len(page.Items) < historyPageLimit {
			return "", nil
		}
		next, ok := newestValidItemID(page.Items)
		if !ok || next == after {
			return "", errors.New("provider forward pagination did not advance while finding oldest message")
		}
		after = next
	}
	return "", nil
}

func isBridgeableHistoryMessage(state *RoomState, m chatgpt.Message) bool {
	if m.ID == "" || m.Created.IsZero() || m.Deleted != nil {
		return false
	}
	if m.Sender != state.DotMember && m.Sender != state.HumanMember {
		return false
	}
	return m.Content.Text != "" || m.Content.Elicitation != nil || len(mappedAttachments(m, nil)) > 0
}

func isNotFoundError(err error) bool {
	var httpErr *chatgpt.HTTPError
	return errors.Is(err, chatgpt.ErrMessageNotFound) || errors.As(err, &httpErr) && httpErr.Status == http.StatusNotFound
}

func shouldAbortBackfillOnError(ctx context.Context, err error) bool {
	if ctx.Err() != nil || isTransportError(err) {
		return true
	}
	var renewalErr *chatgpt.RenewalError
	if errors.As(err, &renewalErr) {
		return true
	}
	var httpErr *chatgpt.HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.Status == http.StatusUnauthorized ||
			(httpErr.Status == http.StatusPaymentRequired && httpErr.Code == "deactivated_workspace") ||
			httpErr.Status == http.StatusTooManyRequests ||
			httpErr.Status >= 500 ||
			httpErr.Challenge
	}
	return false
}

func oldestValidItemID(items []chatgpt.Message) (string, bool) {
	for _, m := range items {
		if m.ID != "" && !m.Created.IsZero() {
			return m.ID, true
		}
	}
	return "", false
}

func newestValidItemID(items []chatgpt.Message) (string, bool) {
	for i := len(items) - 1; i >= 0; i-- {
		if items[i].ID != "" && !items[i].Created.IsZero() {
			return items[i].ID, true
		}
	}
	return "", false
}

func backwardPageCursor(page *chatgpt.Page) (string, bool) {
	if page.Prev != "" {
		return page.Prev, true
	}
	return oldestValidItemID(page.Items)
}

func forwardPageAdvance(items []chatgpt.Message, pageNext string) (string, time.Time, bool) {
	var lastTS time.Time
	lastID := ""
	for i := len(items) - 1; i >= 0; i-- {
		if items[i].ID != "" && !items[i].Created.IsZero() {
			lastID = items[i].ID
			lastTS = items[i].Created
			break
		}
	}
	if pageNext != "" {
		return pageNext, lastTS, true
	}
	if lastID != "" {
		return lastID, lastTS, true
	}
	return "", lastTS, false
}

func (c *Client) runForwardHistoryBatch(ctx context.Context, state *RoomState) (bool, error) {
	step := &forwardHistoryStep{}
	done := make(chan struct{})
	var closeDone sync.Once
	evt := &simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{
			Type:      bridgev2.RemoteEventChatResync,
			PortalKey: c.key(state),
			Sender:    bridgev2.EventSender{Sender: c.dotID(state)},
			MutateContextFunc: func(base context.Context) context.Context {
				return zerolog.Ctx(base).WithContext(ctx)
			},
			PostHandleFunc: func(context.Context, *bridgev2.Portal) {
				closeDone.Do(func() { close(done) })
			},
		},
		CheckNeedsBackfillFunc: func(context.Context, *database.Message) (bool, error) {
			return true, nil
		},
		BundledBackfillData: step,
	}
	result := c.login.QueueRemoteEvent(evt)
	if !result.Success || result.Ignored {
		step.mu.Lock()
		stepErr := step.err
		step.mu.Unlock()
		if stepErr != nil {
			return false, stepErr
		}
		if result.Error != nil {
			return false, result.Error
		}
		if result.Ignored {
			return false, nil
		}
		return false, errors.New("could not queue forward history batch")
	}
	select {
	case <-done:
	case <-ctx.Done():
		return false, ctx.Err()
	}
	step.mu.Lock()
	called, usedCache, completed, stepErr := step.called, step.usedCache, step.completed, step.err
	step.mu.Unlock()
	if stepErr != nil {
		return false, stepErr
	}
	if !called {
		return false, nil
	}
	if !completed {
		return false, errors.New("forward history batch did not complete")
	}
	return usedCache, nil
}

func (c *Client) FetchMessages(ctx context.Context, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	step, _ := params.BundledData.(*forwardHistoryStep)
	if step != nil {
		step.mu.Lock()
		step.called = true
		step.mu.Unlock()
	}
	recordErr := func(err error) (*bridgev2.FetchMessagesResponse, error) {
		if step != nil && err != nil {
			step.mu.Lock()
			step.err = err
			step.mu.Unlock()
		}
		return nil, err
	}
	if params.Portal == nil || params.Portal.Receiver != c.login.ID || params.ThreadRoot != "" {
		return recordErr(errors.New("backfill request does not match this Dot conversation"))
	}
	c.mu.RLock()
	api := c.api
	runCtx := c.runContext
	state := c.meta.Rooms[string(params.Portal.ID)]
	c.mu.RUnlock()
	if api == nil && (runCtx == nil || runCtx.Err() == nil) {
		c.waitForBackfillAPI(ctx)
		c.mu.RLock()
		api = c.api
		runCtx = c.runContext
		state = c.meta.Rooms[string(params.Portal.ID)]
		c.mu.RUnlock()
	}
	if api == nil || runCtx == nil || runCtx.Err() != nil || !c.IsLoggedIn() || state == nil || c.login.Client != c {
		return recordErr(errors.New("ChatGPT connection is not ready for backfill"))
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(runCtx, cancel)
	defer func() { stop(); cancel() }()
	if runCtx.Err() != nil {
		cancel()
	}
	if params.Forward {
		resp, err := c.fetchForwardMessages(ctx, api, state, params, step)
		if err != nil {
			return recordErr(err)
		}
		return resp, nil
	}
	return c.fetchBackwardMessages(ctx, api, state, params)
}

func (c *Client) resetHistoryDiscovery(state *RoomState) error {
	ctx, cancel := context.WithTimeout(c.connector.bridge.BackgroundCtx, 30*time.Second)
	defer cancel()
	c.mu.Lock()
	oldOldest := state.HistoryOldestID
	oldScan := state.HistoryScanBefore
	state.HistoryOldestID = ""
	state.HistoryScanBefore = ""
	err := c.login.Save(ctx)
	if err != nil {
		state.HistoryOldestID = oldOldest
		state.HistoryScanBefore = oldScan
	}
	c.mu.Unlock()
	if err == nil {
		c.clearHistoryCache(state.Profile.Room)
	}
	return err
}

func (c *Client) fetchForwardMessages(ctx context.Context, api *chatgpt.Client, state *RoomState, params bridgev2.FetchMessagesParams, step *forwardHistoryStep) (*bridgev2.FetchMessagesResponse, error) {
	markCompleted := func() {
		if step != nil {
			step.mu.Lock()
			step.completed = true
			step.mu.Unlock()
		}
	}
	setUsedCache := func(used bool) {
		if step != nil {
			step.mu.Lock()
			step.usedCache = used
			step.mu.Unlock()
		}
	}
	setStepErr := func(err error) {
		if step != nil && err != nil {
			step.mu.Lock()
			step.err = err
			step.mu.Unlock()
		}
	}
	c.mu.RLock()
	historyForward := state.HistoryForward
	historyDone := state.HistoryDone
	oldestID := state.HistoryOldestID
	historyCursor := state.HistoryCursor
	linked := state.Linked
	c.mu.RUnlock()
	if !c.forwardBackfillEnabled() || !historyForward || historyDone {
		markCompleted()
		return nil, nil
	}
	room := state.Profile.Room
	if historyCursor == "" {
		if oldestID == "" {
			return &bridgev2.FetchMessagesResponse{
				Forward:                 true,
				MarkRead:                true,
				UpdateBackfillTask:      true,
				HasMore:                 false,
				AggressiveDeduplication: true,
				CompleteCallback:        markCompleted,
			}, nil
		}
		m, usedCache, err := c.loadOldestHistoryMessage(ctx, api, room, oldestID)
		if err != nil {
			if isNotFoundError(err) {
				if resetErr := c.resetHistoryDiscovery(state); resetErr != nil {
					return nil, resetErr
				}
				markCompleted()
				return nil, nil
			}
			return nil, err
		}
		setUsedCache(usedCache)
		batch, err := c.convertBackfillItems(ctx, api, state, params.Portal, []chatgpt.Message{*m}, true, nil)
		if err != nil {
			return nil, err
		}
		return &bridgev2.FetchMessagesResponse{
			Messages:                batch.messages,
			Forward:                 true,
			MarkRead:                true,
			UpdateBackfillTask:      true,
			HasMore:                 false,
			AggressiveDeduplication: true,
			CompleteCallback: func() {
				c.finishBackfillBatch(room, batch)
				c.consumeCachedOldest(room, m.ID)
				if err := c.saveForwardCursor(state, m.ID, m.Created, false); err != nil {
					setStepErr(err)
					return
				}
				markCompleted()
			},
		}, nil
	}
	items, usedCache := c.peekCachedForwardPage(room, historyCursor)
	reachedEnd := false
	pageNext := ""
	if !usedCache {
		page, err := api.Messages(ctx, room, historyCursor)
		if err != nil {
			return nil, err
		}
		sort.SliceStable(page.Items, func(a, b int) bool { return page.Items[a].Created.Before(page.Items[b].Created) })
		items = page.Items
		pageNext = page.Next
		reachedEnd = (len(items) == 0 || len(items) < historyPageLimit) && pageNext == ""
		c.recordPickerAnswers(room, state, items)
		c.rememberMessages(room, items)
	}
	setUsedCache(usedCache)
	if len(items) == 0 {
		if !usedCache && pageNext != "" {
			if pageNext == historyCursor {
				return nil, errors.New("provider forward pagination did not advance")
			}
			return &bridgev2.FetchMessagesResponse{
				Forward:                 true,
				MarkRead:                true,
				AggressiveDeduplication: true,
				CompleteCallback: func() {
					if err := c.saveForwardCursor(state, pageNext, linked, false); err != nil {
						setStepErr(err)
						return
					}
					markCompleted()
				},
			}, nil
		}
		lastTS := linked
		if params.AnchorMessage != nil && !params.AnchorMessage.Timestamp.IsZero() {
			lastTS = params.AnchorMessage.Timestamp
		}
		return &bridgev2.FetchMessagesResponse{
			Forward:                 true,
			MarkRead:                true,
			UpdateBackfillTask:      params.AnchorMessage == nil,
			HasMore:                 false,
			AggressiveDeduplication: true,
			CompleteCallback: func() {
				if err := c.saveForwardCursor(state, historyCursor, lastTS, true); err != nil {
					setStepErr(err)
					return
				}
				c.clearHistoryCache(room)
				markCompleted()
			},
		}, nil
	}
	if params.AnchorMessage == nil {
		for idx, candidate := range items {
			if !isBridgeableHistoryMessage(state, candidate) {
				continue
			}
			batch, err := c.convertBackfillItems(ctx, api, state, params.Portal, []chatgpt.Message{candidate}, true, nil)
			if err != nil {
				return nil, err
			}
			if len(batch.messages) == 0 {
				continue
			}
			isLast := idx == len(items)-1
			done := reachedEnd && isLast
			nextCursor := candidate.ID
			if isLast && !usedCache && pageNext != "" {
				nextCursor = pageNext
			}
			return &bridgev2.FetchMessagesResponse{
				Messages:                batch.messages,
				Forward:                 true,
				MarkRead:                true,
				UpdateBackfillTask:      true,
				HasMore:                 false,
				AggressiveDeduplication: true,
				CompleteCallback: func() {
					c.finishBackfillBatch(room, batch)
					if usedCache {
						c.consumeCachedForwardPrefix(room, idx, nextCursor)
					}
					if err := c.saveForwardCursor(state, nextCursor, candidate.Created, done); err != nil {
						setStepErr(err)
						return
					}
					if done {
						c.clearHistoryCache(room)
					}
					markCompleted()
				},
			}, nil
		}
		nextCursor, lastTS, ok := forwardPageAdvance(items, pageNext)
		if !reachedEnd && (!ok || nextCursor == historyCursor) {
			return nil, errors.New("provider forward pagination did not advance")
		}
		if !ok {
			nextCursor = historyCursor
		}
		if lastTS.IsZero() {
			lastTS = linked
		}
		return &bridgev2.FetchMessagesResponse{
			Forward:                 true,
			MarkRead:                true,
			UpdateBackfillTask:      reachedEnd,
			HasMore:                 false,
			AggressiveDeduplication: true,
			CompleteCallback: func() {
				if usedCache {
					c.popCachedForwardPage(room, nextCursor)
				}
				if err := c.saveForwardCursor(state, nextCursor, lastTS, reachedEnd); err != nil {
					setStepErr(err)
					return
				}
				if reachedEnd {
					c.clearHistoryCache(room)
				}
				markCompleted()
			},
		}, nil
	}
	nextCursor, lastTS, ok := forwardPageAdvance(items, pageNext)
	if !reachedEnd && (!ok || nextCursor == historyCursor) {
		return nil, errors.New("provider forward pagination did not advance")
	}
	if !ok {
		nextCursor = historyCursor
	}
	if lastTS.IsZero() {
		lastTS = linked
	}
	batch, err := c.convertBackfillItems(ctx, api, state, params.Portal, items, true, params.AnchorMessage)
	if err != nil {
		return nil, err
	}
	return &bridgev2.FetchMessagesResponse{
		Messages:                batch.messages,
		Forward:                 true,
		MarkRead:                true,
		AggressiveDeduplication: true,
		CompleteCallback: func() {
			c.finishBackfillBatch(room, batch)
			if usedCache {
				c.popCachedForwardPage(room, nextCursor)
			}
			if err := c.saveForwardCursor(state, nextCursor, lastTS, reachedEnd); err != nil {
				setStepErr(err)
				return
			}
			if reachedEnd {
				c.clearHistoryCache(room)
			}
			markCompleted()
		},
	}, nil
}

func (c *Client) fetchBackwardMessages(ctx context.Context, api *chatgpt.Client, state *RoomState, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	c.mu.RLock()
	historyForward := state.HistoryForward
	historyDone := state.HistoryDone
	baseline := state.Baseline
	linked := state.Linked
	c.mu.RUnlock()
	if c.forwardBackfillEnabled() && historyForward && !historyDone {
		return &bridgev2.FetchMessagesResponse{Forward: false, MarkRead: true, HasMore: false}, nil
	}
	room := state.Profile.Room
	limit := params.Count
	if limit <= 0 || limit > historyPageLimit {
		limit = historyPageLimit
	}
	before := string(params.Cursor)
	includeBaseline := false
	if before == "" {
		if params.AnchorMessage != nil {
			if isTaskItem(params.AnchorMessage.ID) && params.AnchorMessage.ThreadRoot != "" {
				before = string(params.AnchorMessage.ThreadRoot)
			} else {
				before = string(params.AnchorMessage.ID)
			}
		} else if baseline != "" {
			before = baseline
			includeBaseline = true
		}
	}
	seen := make(map[string]bool)
	for attempt := 0; attempt < maxEmptyBackwardPages; attempt++ {
		if seen[before] {
			return nil, errors.New("provider backward pagination repeated")
		}
		seen[before] = true
		var baselineMsg *chatgpt.Message
		if includeBaseline {
			includeBaseline = false
			fetched, err := api.Message(ctx, room, baseline)
			if err != nil && !isNotFoundError(err) {
				return nil, err
			}
			if err == nil && fetched != nil {
				baselineMsg = fetched
			}
		}
		pageLimit := limit
		if baselineMsg != nil && pageLimit > 1 {
			pageLimit = limit - 1
		}
		page, err := api.MessagesBefore(ctx, room, before, pageLimit)
		if err != nil {
			return nil, err
		}
		items := slices.Clone(page.Items)
		if baselineMsg != nil {
			duplicate := false
			for _, item := range items {
				if item.ID == baselineMsg.ID {
					duplicate = true
					break
				}
			}
			if !duplicate {
				items = append(items, *baselineMsg)
			}
		}
		if len(items) == 0 && page.Prev == "" {
			c.clearHistoryCache(room)
			return &bridgev2.FetchMessagesResponse{Forward: false, MarkRead: true, HasMore: false, AggressiveDeduplication: true}, nil
		}
		sort.SliceStable(items, func(a, b int) bool { return items[a].Created.Before(items[b].Created) })
		c.recordPickerAnswers(room, state, items)
		c.rememberMessages(room, items)
		hasMore := len(page.Items) >= pageLimit || page.Prev != ""
		nextBefore, ok := backwardPageCursor(page)
		if !ok && baselineMsg != nil {
			nextBefore = baselineMsg.ID
			ok = nextBefore != ""
		}
		if hasMore && (!ok || nextBefore == before) {
			return nil, errors.New("provider backward pagination did not advance")
		}
		if params.AnchorMessage == nil && !linked.IsZero() {
			filtered := items[:0]
			for _, item := range items {
				if item.ID == baseline || !item.Created.After(linked) {
					filtered = append(filtered, item)
				}
			}
			items = filtered
		}
		batch, err := c.convertBackfillItems(ctx, api, state, params.Portal, items, false, params.AnchorMessage)
		if err != nil {
			return nil, err
		}
		if len(batch.messages) > 0 || !hasMore {
			return &bridgev2.FetchMessagesResponse{
				Messages:                batch.messages,
				Cursor:                  networkid.PaginationCursor(nextBefore),
				HasMore:                 hasMore,
				Forward:                 false,
				MarkRead:                true,
				AggressiveDeduplication: true,
				CompleteCallback: func() {
					c.finishBackfillBatch(room, batch)
					if !hasMore {
						c.clearHistoryCache(room)
					}
				},
			}, nil
		}
		before = nextBefore
	}
	return &bridgev2.FetchMessagesResponse{
		Cursor:                  networkid.PaginationCursor(before),
		HasMore:                 true,
		Forward:                 false,
		MarkRead:                true,
		AggressiveDeduplication: true,
	}, nil
}

func (c *Client) convertBackfillItems(ctx context.Context, api *chatgpt.Client, state *RoomState, portal *bridgev2.Portal, items []chatgpt.Message, forward bool, anchor *database.Message) (*backfilledBatchMeta, error) {
	dotSender := bridgev2.EventSender{Sender: c.dotID(state)}
	humanSender := bridgev2.EventSender{Sender: c.GetUserID(), SenderLogin: c.login.ID, IsFromMe: true}
	dotIntent, dotOK := portal.GetIntentFor(ctx, dotSender, c.login, bridgev2.RemoteEventMessage)
	humanIntent, humanOK := portal.GetIntentFor(ctx, humanSender, c.login, bridgev2.RemoteEventMessage)
	batchByID := make(map[string]chatgpt.Message, len(items))
	var batchMaxMainTS time.Time
	for _, m := range items {
		if m.ID != "" {
			batchByID[m.ID] = m
		}
		if !m.Created.IsZero() && m.Created.After(batchMaxMainTS) {
			batchMaxMainTS = m.Created
		}
	}
	type itemResult struct {
		messages  []*bridgev2.BackfillMessage
		taskItems []backfilledTaskItem
		unsettled bool
		msgID     string
	}
	results := make([]itemResult, len(items))
	workCtx, cancelWork := context.WithCancel(ctx)
	defer cancelWork()
	var firstErrOnce sync.Once
	var firstErr error
	recordFirstErr := func(err error) {
		if err == nil {
			return
		}
		firstErrOnce.Do(func() {
			firstErr = err
			cancelWork()
		})
	}
	sem := make(chan struct{}, backfillConcurrency)
	var wg sync.WaitGroup
	for i, raw := range items {
		if !isBridgeableHistoryMessage(state, raw) {
			continue
		}
		var sender bridgev2.EventSender
		var intent bridgev2.MatrixAPI
		if raw.Sender == state.DotMember {
			if !dotOK {
				return nil, errors.New("could not resolve Dot Matrix intent for history backfill")
			}
			sender, intent = dotSender, dotIntent
		} else if raw.Sender == state.HumanMember {
			if !humanOK {
				return nil, errors.New("could not resolve user Matrix intent for history backfill")
			}
			sender, intent = humanSender, humanIntent
		} else {
			continue
		}
		wg.Add(1)
		go func(idx int, m chatgpt.Message, sender bridgev2.EventSender, intent bridgev2.MatrixAPI) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-workCtx.Done():
				return
			}
			msgs, tasks, unsettled, err := c.convertBackfillMessage(workCtx, api, state, portal, intent, sender, m, batchByID, forward, anchor, batchMaxMainTS)
			if err != nil {
				recordFirstErr(err)
				return
			}
			results[idx] = itemResult{messages: msgs, taskItems: tasks, unsettled: unsettled, msgID: m.ID}
		}(i, raw, sender, intent)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	out := &backfilledBatchMeta{}
	for _, res := range results {
		out.messages = append(out.messages, res.messages...)
		out.taskItems = append(out.taskItems, res.taskItems...)
		if res.unsettled {
			out.unsettled = append(out.unsettled, res.msgID)
		}
	}
	sort.SliceStable(out.messages, func(i, j int) bool {
		return out.messages[i].Timestamp.Before(out.messages[j].Timestamp)
	})
	return out, nil
}

func (c *Client) convertBackfillMessage(
	ctx context.Context,
	api *chatgpt.Client,
	state *RoomState,
	portal *bridgev2.Portal,
	intent bridgev2.MatrixAPI,
	sender bridgev2.EventSender,
	m chatgpt.Message,
	batchByID map[string]chatgpt.Message,
	forward bool,
	anchor *database.Message,
	batchMaxMainTS time.Time,
) ([]*bridgev2.BackfillMessage, []backfilledTaskItem, bool, error) {
	c.warnUnrecognized(m, nil)
	if err := c.normalizeBackfillPrompt(ctx, api, state, &m); err != nil {
		return nil, nil, false, err
	}
	loadedThreads, unsettled, err := c.fetchBackfillThreads(ctx, api, state, &m)
	if err != nil {
		return nil, nil, false, err
	}
	converted, err := c.convertIncomingMessage(ctx, state, portal, intent, m, nil, false)
	if err != nil {
		return nil, nil, false, err
	}
	if len(converted.Parts) == 0 {
		return nil, nil, false, nil
	}
	if converted.ReplyTo != nil {
		if err = c.resolveBackfillReply(ctx, api, state, converted, batchByID); err != nil {
			return nil, nil, false, err
		}
	}
	ts := clampBackfillTimestamp(m.Created, forward, anchor)
	mainMsg := &bridgev2.BackfillMessage{
		ConvertedMessage: converted,
		Sender:           sender,
		ID:               networkid.MessageID(m.ID),
		Timestamp:        ts,
		Reactions:        c.backfillReactions(state, m, ts),
	}
	taskMessages, taskRecords := c.buildBackfillTaskMessages(ctx, state, portal, m, loadedThreads, converted.ThreadRoot, ts, forward, anchor, batchMaxMainTS)
	msgs := make([]*bridgev2.BackfillMessage, 0, 1+len(taskMessages))
	msgs = append(msgs, mainMsg)
	msgs = append(msgs, taskMessages...)
	return msgs, taskRecords, unsettled, nil
}

func clampBackfillTimestamp(ts time.Time, forward bool, anchor *database.Message) time.Time {
	if anchor == nil || anchor.Timestamp.IsZero() {
		return ts
	}
	if forward && ts.Before(anchor.Timestamp) {
		return anchor.Timestamp
	}
	if !forward && ts.After(anchor.Timestamp) {
		return anchor.Timestamp.Add(-time.Millisecond)
	}
	return ts
}

func (c *Client) normalizeBackfillPrompt(ctx context.Context, api *chatgpt.Client, state *RoomState, m *chatgpt.Message) error {
	if m.Sender != state.DotMember {
		return nil
	}
	if e := m.Content.Elicitation; e != nil && (e.Status == "" || e.Status == "pending") {
		observed, err := api.ReadElicitation(ctx, state.Profile.Room, m.ID)
		if err != nil {
			if shouldAbortBackfillOnError(ctx, err) {
				return err
			}
			copied := *e
			copied.Status = "expired"
			m.Content.Elicitation = &copied
			return nil
		}
		if !observed.CanRespond || observed.Runtime != "" && observed.Runtime != "pending" {
			status := observed.Runtime
			if status == "" || status == "pending" {
				status = "expired"
			}
			copied := *e
			copied.Status = status
			m.Content.Elicitation = &copied
		}
		return nil
	}
	if picker, ok := m.OptionPicker(); ok && picker.Selected == nil && m.Content.Elicitation == nil {
		selected, known := c.cachedPickerAnswer(state.Profile.Room, m.ID)
		if !known {
			outcome, err := c.optionPickerOutcome(ctx, api, state, m, picker)
			if err != nil {
				if shouldAbortBackfillOnError(ctx, err) {
					return err
				}
				return nil
			}
			if outcome == "" {
				return nil
			}
			selected = -1
		}
		cloned := maps.Clone(m.Metadata)
		if cloned == nil {
			cloned = make(map[string]json.RawMessage)
		}
		raw, err := json.Marshal(chatgpt.OptionPicker{Options: picker.Options, Selected: &selected})
		if err == nil {
			cloned["option_picker"] = raw
			m.Metadata = cloned
		}
	}
	return nil
}

func (c *Client) fetchBackfillThreads(ctx context.Context, api *chatgpt.Client, state *RoomState, m *chatgpt.Message) ([]backfilledThread, bool, error) {
	attachments := mappedAttachments(*m, nil)
	var threadIDs []string
	seen := make(map[string]bool)
	for _, attachment := range attachments {
		if attachment.Type == "thread" && attachment.ThreadID != "" && !seen[attachment.ThreadID] {
			seen[attachment.ThreadID] = true
			threadIDs = append(threadIDs, attachment.ThreadID)
		}
	}
	if len(threadIDs) == 0 {
		return nil, false, nil
	}
	m.Threads = make(map[string]*chatgpt.ThreadStatus, len(threadIDs))
	loaded := make([]backfilledThread, 0, len(threadIDs))
	for _, threadID := range threadIDs {
		request := *m
		request.Content.Attachments = slices.Clone(m.Content.Attachments)
		raw, _ := json.Marshal(incomingAttachment{Type: "thread", ThreadID: threadID})
		request.Content.Attachments = append(request.Content.Attachments, raw)
		status, err := api.Thread(ctx, state.Profile.Room, request, threadID)
		if err != nil {
			if shouldAbortBackfillOnError(ctx, err) {
				return nil, false, err
			}
			m.Threads[threadID] = &chatgpt.ThreadStatus{ID: threadID, Status: "unavailable"}
			continue
		}
		m.Threads[threadID] = status
		turns, err := api.TaskTurns(ctx, state.Profile.Room, request, threadID, func(string) bool { return false })
		if err != nil {
			if shouldAbortBackfillOnError(ctx, err) {
				return nil, false, err
			}
			c.login.Log.Warn().Err(err).Str("task_id", threadID).Msg("Could not backfill ChatGPT task replies")
			continue
		}
		loaded = append(loaded, backfilledThread{id: threadID, turns: turns})
	}
	return loaded, !threadsSettled(m.Threads), nil
}

func (c *Client) buildBackfillTaskMessages(
	ctx context.Context,
	state *RoomState,
	portal *bridgev2.Portal,
	m chatgpt.Message,
	loaded []backfilledThread,
	cardThreadRoot *networkid.MessageID,
	mainTS time.Time,
	forward bool,
	anchor *database.Message,
	batchMaxMainTS time.Time,
) ([]*bridgev2.BackfillMessage, []backfilledTaskItem) {
	if len(loaded) == 0 {
		return nil, nil
	}
	rootID := networkid.MessageID(m.ID)
	if cardThreadRoot != nil && *cardThreadRoot != "" {
		rootID = *cardThreadRoot
	}
	canBatchSend := portal.Bridge.Matrix.GetCapabilities().BatchSending
	var rootMXID, prevMXID id.EventID
	if canBatchSend {
		if rootID == networkid.MessageID(m.ID) {
			rootMXID = portal.Bridge.Matrix.GenerateDeterministicEventID(portal.MXID, portal.PortalKey, rootID, firstIncomingPartID(m))
			prevMXID = rootMXID
		} else {
			if rootMsg, err := c.connector.bridge.DB.Message.GetFirstPartByID(ctx, c.login.ID, rootID); err == nil && rootMsg != nil {
				rootMXID = rootMsg.MXID
			} else {
				rootMXID = portal.Bridge.Matrix.GenerateDeterministicEventID(portal.MXID, portal.PortalKey, rootID, "")
			}
			prevMXID = rootMXID
			if lastMsg, err := c.connector.bridge.DB.Message.GetLastThreadMessage(ctx, c.key(state), rootID); err == nil && lastMsg != nil && lastMsg.MXID != "" {
				prevMXID = lastMsg.MXID
			}
		}
	}
	bridgedItems := make(map[networkid.MessageID]bool)
	var taskMsgs []*bridgev2.BackfillMessage
	var taskRecords []backfilledTaskItem
	prevTS := mainTS
	for _, th := range loaded {
		for _, turn := range th.turns {
			for _, item := range turn.Items {
				itemID := taskItemID(th.id, item.ID)
				if bridgedItems[itemID] {
					continue
				}
				bridgedItems[itemID] = true
				itemSender := bridgev2.EventSender{Sender: c.dotID(state)}
				if item.FromUser {
					itemSender = bridgev2.EventSender{Sender: c.GetUserID(), SenderLogin: c.login.ID, IsFromMe: true}
				}
				ts := item.Timestamp
				if ts.IsZero() || ts.Before(prevTS) {
					ts = prevTS
				}
				if forward && !batchMaxMainTS.IsZero() && ts.After(batchMaxMainTS) {
					ts = batchMaxMainTS
				}
				ts = clampBackfillTimestamp(ts, forward, anchor)
				if ts.Before(prevTS) {
					ts = prevTS
				}
				prevTS = ts
				content := renderText(item.Text)
				converted := &bridgev2.ConvertedMessage{
					Parts: []*bridgev2.ConvertedMessagePart{{Type: event.EventMessage, Content: content, DBMetadata: &MessageMetadata{}}},
				}
				if canBatchSend {
					content.GetRelatesTo().SetThread(rootMXID, prevMXID)
					prevMXID = portal.Bridge.Matrix.GenerateDeterministicEventID(portal.MXID, portal.PortalKey, itemID, "")
					taskRecords = append(taskRecords, backfilledTaskItem{id: itemID, threadRoot: rootID})
				} else {
					rootCopy := rootID
					converted.ThreadRoot = &rootCopy
				}
				taskMsgs = append(taskMsgs, &bridgev2.BackfillMessage{
					ConvertedMessage: converted,
					Sender:           itemSender,
					ID:               itemID,
					Timestamp:        ts,
				})
			}
		}
	}
	return taskMsgs, taskRecords
}

func (c *Client) resolveBackfillReply(ctx context.Context, api *chatgpt.Client, state *RoomState, converted *bridgev2.ConvertedMessage, batchByID map[string]chatgpt.Message) error {
	targetID := converted.ReplyTo.MessageID
	part, err := c.connector.bridge.DB.Message.GetFirstPartByID(ctx, c.login.ID, targetID)
	if err != nil {
		return err
	}
	if part != nil {
		partID := part.PartID
		converted.ReplyTo.PartID = &partID
		converted.ThreadRoot, err = c.replyTargetThread(ctx, state, targetID)
		return err
	}
	target, ok := batchByID[string(targetID)]
	if !ok {
		target, ok = c.cachedMessage(state.Profile.Room, string(targetID))
	}
	if !ok {
		fetched, err := api.Message(ctx, state.Profile.Room, string(targetID))
		if err != nil {
			if isNotFoundError(err) {
				converted.ReplyTo = nil
				return nil
			}
			return err
		}
		target = *fetched
		c.rememberMessages(state.Profile.Room, []chatgpt.Message{target})
	}
	if !isBridgeableHistoryMessage(state, target) {
		converted.ReplyTo = nil
		return nil
	}
	partID := firstIncomingPartID(target)
	converted.ReplyTo.PartID = &partID
	converted.ReplyToRoom = c.key(state)
	if target.Sender == state.HumanMember {
		converted.ReplyToUser = c.GetUserID()
		converted.ReplyToLogin = c.login.ID
	} else if target.Sender == state.DotMember {
		converted.ReplyToUser = c.dotID(state)
	}
	return nil
}

func firstIncomingPartID(m chatgpt.Message) networkid.PartID {
	attachments := mappedAttachments(m, nil)
	if len(attachments) == 0 {
		return ""
	}
	first := attachments[0].PartID
	for _, attachment := range attachments[1:] {
		if attachment.PartID < first {
			first = attachment.PartID
		}
	}
	return first
}

func (c *Client) backfillReactions(state *RoomState, m chatgpt.Message, baseTS time.Time) []*bridgev2.BackfillReaction {
	if len(m.Reactions) == 0 || m.Deleted != nil {
		return nil
	}
	partID := networkid.PartID("")
	if attachments := mappedAttachments(m, nil); len(attachments) > 0 {
		partID = attachments[0].PartID
	}
	var reactions []*bridgev2.BackfillReaction
	for _, pair := range []struct {
		member string
		sender bridgev2.EventSender
	}{
		{state.DotMember, bridgev2.EventSender{Sender: c.dotID(state)}},
		{state.HumanMember, bridgev2.EventSender{Sender: c.GetUserID(), SenderLogin: c.login.ID, IsFromMe: true}},
	} {
		if emoji := m.Reactions[pair.member]; emoji != "" {
			target := partID
			reactions = append(reactions, &bridgev2.BackfillReaction{
				Sender:     pair.sender,
				Emoji:      emoji,
				Timestamp:  baseTS.Add(10 * time.Millisecond),
				TargetPart: &target,
			})
		}
	}
	return reactions
}

func (c *Client) finishBackfillBatch(room string, batch *backfilledBatchMeta) {
	if len(batch.taskItems) > 0 {
		ctx, cancel := context.WithTimeout(c.connector.bridge.BackgroundCtx, 30*time.Second)
		defer cancel()
		for _, item := range batch.taskItems {
			part, err := c.connector.bridge.DB.Message.GetFirstPartByID(ctx, c.login.ID, item.id)
			if err != nil || part == nil || part.ThreadRoot == item.threadRoot {
				continue
			}
			part.ThreadRoot = item.threadRoot
			if err = c.connector.bridge.DB.Message.Update(ctx, part); err != nil {
				c.login.Log.Warn().Err(err).Str("message_id", string(item.id)).Msg("Could not persist task item thread root after backfill")
			}
		}
	}
	for _, msgID := range batch.unsettled {
		c.requestRefresh(room, msgID, true)
	}
}

func (c *Client) saveForwardCursor(state *RoomState, lastID string, lastTS time.Time, done bool) error {
	ctx, cancel := context.WithTimeout(c.connector.bridge.BackgroundCtx, 30*time.Second)
	defer cancel()
	c.mu.Lock()
	defer c.mu.Unlock()
	oldCursor := state.HistoryCursor
	oldDone := state.HistoryDone
	oldLiveCursor := state.Cursor
	oldBaseline := state.Baseline
	oldLinked := state.Linked
	oldOverlap := state.Overlap
	oldSynced := c.meta.ConfirmationsSynced
	oldVersion := c.meta.ConfirmationVersion
	oldRescan := c.meta.Rescan
	if lastID != "" {
		state.HistoryCursor = lastID
	}
	if done {
		state.HistoryDone = true
		if lastID != "" {
			state.Cursor = lastID
			state.Baseline = lastID
			state.Overlap = []string{lastID}
		}
		if !lastTS.IsZero() {
			state.Linked = lastTS
		}
		c.meta.ConfirmationsSynced = true
		c.meta.ConfirmationVersion = confirmationRenderingVersion
		c.meta.Rescan = false
	}
	if err := c.login.Save(ctx); err != nil {
		state.HistoryCursor = oldCursor
		state.HistoryDone = oldDone
		state.Cursor = oldLiveCursor
		state.Baseline = oldBaseline
		state.Linked = oldLinked
		state.Overlap = oldOverlap
		c.meta.ConfirmationsSynced = oldSynced
		c.meta.ConfirmationVersion = oldVersion
		c.meta.Rescan = oldRescan
		return err
	}
	return nil
}

func (c *Client) appendHistoryPages(room, startBefore string, pages [][]chatgpt.Message, endBefore string) {
	if len(pages) == 0 {
		return
	}
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	if c.historyCache == nil {
		c.historyCache = make(map[string]*roomHistoryCache)
	}
	cache := c.historyCache[room]
	if cache == nil || (len(cache.pages) > 0 && cache.lastBefore != startBefore) {
		cache = &roomHistoryCache{}
		c.historyCache[room] = cache
	}
	for _, page := range pages {
		cache.pages = append(cache.pages, slices.Clone(page))
	}
	if len(cache.pages) > maxCachedHistoryPages {
		cache.pages = cache.pages[len(cache.pages)-maxCachedHistoryPages:]
	}
	cache.lastBefore = endBefore
}

func (c *Client) loadOldestHistoryMessage(ctx context.Context, api *chatgpt.Client, room, oldestID string) (*chatgpt.Message, bool, error) {
	c.historyMu.Lock()
	if cache := c.historyCache[room]; cache != nil {
		for i := len(cache.pages) - 1; i >= 0; i-- {
			for _, m := range cache.pages[i] {
				if m.ID == oldestID {
					copied := m
					c.historyMu.Unlock()
					return &copied, true, nil
				}
			}
		}
	}
	c.historyMu.Unlock()
	m, err := api.Message(ctx, room, oldestID)
	return m, false, err
}

func (c *Client) consumeCachedOldest(room, oldestID string) {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	cache := c.historyCache[room]
	if cache == nil || len(cache.pages) == 0 {
		return
	}
	for len(cache.pages) > 0 {
		lastIdx := len(cache.pages) - 1
		page := cache.pages[lastIdx]
		found := -1
		for i, m := range page {
			if m.ID == oldestID {
				found = i
				break
			}
		}
		if found == -1 {
			cache.pages = cache.pages[:lastIdx]
			continue
		}
		if found+1 < len(page) {
			cache.pages[lastIdx] = page[found+1:]
		} else {
			cache.pages = cache.pages[:lastIdx]
		}
		cache.nextAfter = oldestID
		return
	}
}

func (c *Client) consumeCachedForwardPrefix(room string, idx int, nextCursor string) {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	cache := c.historyCache[room]
	if cache == nil || len(cache.pages) == 0 {
		return
	}
	lastIdx := len(cache.pages) - 1
	page := cache.pages[lastIdx]
	if idx+1 < len(page) {
		cache.pages[lastIdx] = page[idx+1:]
	} else {
		cache.pages = cache.pages[:lastIdx]
	}
	cache.nextAfter = nextCursor
}

func (c *Client) peekCachedForwardPage(room, after string) ([]chatgpt.Message, bool) {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	cache := c.historyCache[room]
	if cache == nil || len(cache.pages) == 0 || cache.nextAfter != after {
		return nil, false
	}
	return slices.Clone(cache.pages[len(cache.pages)-1]), true
}

func (c *Client) popCachedForwardPage(room, lastID string) {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	cache := c.historyCache[room]
	if cache == nil || len(cache.pages) == 0 {
		return
	}
	cache.pages = cache.pages[:len(cache.pages)-1]
	cache.nextAfter = lastID
}

func (c *Client) recordPickerAnswers(room string, state *RoomState, items []chatgpt.Message) {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	for _, m := range items {
		if sel, ok := m.OptionPickerSelection(); ok && m.Deleted == nil && m.Sender == state.HumanMember {
			if c.pickerAnswers == nil {
				c.pickerAnswers = make(map[string]map[string]int)
			}
			if c.pickerAnswers[room] == nil {
				c.pickerAnswers[room] = make(map[string]int)
			}
			c.pickerAnswers[room][m.ReplyTo.MessageID] = sel
		}
	}
}

func (c *Client) cachedPickerAnswer(room, messageID string) (int, bool) {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	sel, ok := c.pickerAnswers[room][messageID]
	return sel, ok
}

func (c *Client) rememberMessages(room string, items []chatgpt.Message) {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	if c.messageCache == nil {
		c.messageCache = make(map[string]map[string]chatgpt.Message)
	}
	cache := c.messageCache[room]
	if cache == nil {
		cache = make(map[string]chatgpt.Message, len(items))
		c.messageCache[room] = cache
	}
	if len(cache)+len(items) > maxCachedMessages {
		clear(cache)
	}
	for _, m := range items {
		if m.ID != "" {
			cache[m.ID] = m
		}
	}
}

func (c *Client) cachedMessage(room, messageID string) (chatgpt.Message, bool) {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	m, ok := c.messageCache[room][messageID]
	return m, ok
}

func (c *Client) recordBackfillMediaFailure(key string) int {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	if c.backfillMediaFails == nil {
		c.backfillMediaFails = make(map[string]int)
	}
	c.backfillMediaFails[key]++
	count := c.backfillMediaFails[key]
	if count >= maxMessageAttempts {
		delete(c.backfillMediaFails, key)
	}
	return count
}

func (c *Client) clearBackfillMediaFailure(key string) {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	delete(c.backfillMediaFails, key)
}

func (c *Client) clearHistoryCache(room string) {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	delete(c.historyCache, room)
	delete(c.pickerAnswers, room)
	delete(c.messageCache, room)
}
