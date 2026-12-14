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
)

type roomHistoryCache struct {
	nextAfter string
	pages     [][]chatgpt.Message
}

type forwardHistoryStep struct {
	usedCache bool
	completed bool
	err       error
}

type backfilledTaskItem struct {
	id         networkid.MessageID
	threadRoot networkid.MessageID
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

func (c *Client) hasPendingForwardHistory() bool {
	if !c.backfillEnabled() {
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

func (c *Client) resumeInterruptedBackfill(ctx context.Context, key networkid.PortalKey) {
	task, err := c.connector.bridge.DB.BackfillTask.GetNextForPortal(ctx, key, true)
	if err != nil || task == nil || task.UserLoginID != c.login.ID || task.IsDone || task.QueueDone {
		return
	}
	if !task.DispatchedAt.IsZero() && task.DispatchedAt.Before(c.connector.startedAt) && task.CompletedAt.IsZero() {
		task.NextDispatchMinTS = time.Now()
		if err = c.connector.bridge.DB.BackfillTask.Update(ctx, task); err != nil {
			c.login.Log.Warn().Err(err).Object("portal_key", key).Msg("Could not resume interrupted backfill task")
		}
	}
}

func (c *Client) advanceForwardHistory(ctx context.Context, api *chatgpt.Client) (time.Duration, error) {
	c.mu.RLock()
	rooms := make([]*RoomState, 0, len(c.meta.Rooms))
	for _, state := range c.meta.Rooms {
		if state.HistoryForward && !state.HistoryDone {
			rooms = append(rooms, state)
		}
	}
	c.mu.RUnlock()
	for _, state := range rooms {
		if state.HistoryOldestID == "" {
			done, err := c.discoverHistoryChunk(ctx, api, state)
			if err != nil {
				return 0, err
			}
			if !done {
				return historyDiscoveryDelay, nil
			}
			if state.HistoryDone {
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
	seen := make(map[string]bool)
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
	for i := 0; i < historyDiscoveryChunk; i++ {
		if seen[before] {
			return false, errors.New("provider backward pagination repeated during history discovery")
		}
		seen[before] = true
		page, err := api.MessagesBefore(ctx, room, before, historyPageLimit)
		if err != nil {
			if advanced {
				_ = saveBefore(before)
			}
			return false, err
		}
		sort.SliceStable(page.Items, func(a, b int) bool { return page.Items[a].Created.Before(page.Items[b].Created) })
		c.recordPickerAnswers(room, state, page.Items)
		if len(page.Items) > 0 {
			c.rememberMessages(room, page.Items)
			c.pushHistoryPage(room, page.Items)
			before = page.Items[0].ID
			advanced = true
		}
		if len(page.Items) < historyPageLimit {
			oldestID, err := c.findOldestBridgeableID(ctx, api, state, before)
			if err != nil {
				return false, err
			}
			if oldestID == "" {
				c.mu.Lock()
				state.HistoryScanBefore = ""
				state.HistoryDone = true
				c.meta.ConfirmationsSynced = true
				c.meta.ConfirmationVersion = confirmationRenderingVersion
				c.meta.Rescan = false
				err = c.login.Save(ctx)
				c.mu.Unlock()
				if err != nil {
					return false, err
				}
				c.clearHistoryCache(room)
				portal, err := c.connector.bridge.GetPortalByKey(ctx, c.key(state))
				if err != nil {
					return false, err
				}
				if portal.MXID == "" {
					if err = portal.CreateMatrixRoom(ctx, c.login, c.chatInfo(state)); err != nil {
						return false, err
					}
				}
				return true, nil
			}
			c.mu.Lock()
			state.HistoryOldestID = oldestID
			state.HistoryScanBefore = ""
			err = c.login.Save(ctx)
			c.mu.Unlock()
			return err == nil, err
		}
		if i+1 < historyDiscoveryChunk && !wait(ctx, historyDiscoveryDelay) {
			if advanced {
				_ = saveBefore(before)
			}
			return false, ctx.Err()
		}
	}
	if err := saveBefore(before); err != nil {
		return false, err
	}
	return false, nil
}

func (c *Client) findOldestBridgeableID(ctx context.Context, api *chatgpt.Client, state *RoomState, oldestSeen string) (string, error) {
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
		if m, err := api.Message(ctx, room, oldestSeen); err == nil && m != nil && isBridgeableHistoryMessage(state, *m) {
			return m.ID, nil
		}
	}
	after := oldestSeen
	seen := make(map[string]bool)
	for after != "" && !seen[after] {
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
		if len(page.Items) < historyPageLimit && page.Next == "" {
			return "", nil
		}
		next := page.Items[len(page.Items)-1].ID
		if page.Next != "" {
			next = page.Next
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

func (c *Client) runForwardHistoryBatch(ctx context.Context, state *RoomState) (bool, error) {
	step := &forwardHistoryStep{}
	evt := &simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{
			Type:      bridgev2.RemoteEventChatResync,
			PortalKey: c.key(state),
			Sender:    bridgev2.EventSender{Sender: c.dotID(state)},
			MutateContextFunc: func(base context.Context) context.Context {
				return zerolog.Ctx(base).WithContext(ctx)
			},
		},
		CheckNeedsBackfillFunc: func(context.Context, *database.Message) (bool, error) {
			return true, nil
		},
		BundledBackfillData: step,
	}
	result := c.login.QueueRemoteEvent(evt)
	if !result.Success {
		if step.err != nil {
			return false, step.err
		}
		if result.Error != nil {
			return false, result.Error
		}
		return false, errors.New("could not queue forward history batch")
	}
	if step.err != nil {
		return false, step.err
	}
	if !step.completed {
		return false, errors.New("forward history batch did not complete")
	}
	return step.usedCache, nil
}

func (c *Client) FetchMessages(ctx context.Context, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	step, _ := params.BundledData.(*forwardHistoryStep)
	recordErr := func(err error) (*bridgev2.FetchMessagesResponse, error) {
		if step != nil && err != nil {
			step.err = err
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
		waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		c.waitForConnect(waitCtx)
		cancel()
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

func (c *Client) fetchForwardMessages(ctx context.Context, api *chatgpt.Client, state *RoomState, params bridgev2.FetchMessagesParams, step *forwardHistoryStep) (*bridgev2.FetchMessagesResponse, error) {
	if !state.HistoryForward || state.HistoryDone {
		return nil, nil
	}
	room := state.Profile.Room
	if params.AnchorMessage == nil || state.HistoryCursor == "" {
		if state.HistoryOldestID == "" {
			return nil, errors.New("oldest Dot message is not discovered yet")
		}
		m, usedCache, err := c.loadOldestHistoryMessage(ctx, api, room, state.HistoryOldestID)
		if err != nil {
			return nil, err
		}
		if step != nil {
			step.usedCache = usedCache
		}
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
					if step != nil {
						step.err = err
					}
					return
				}
				if step != nil {
					step.completed = true
				}
			},
		}, nil
	}
	items, usedCache := c.peekCachedForwardPage(room, state.HistoryCursor)
	reachedEnd := false
	if !usedCache {
		page, err := api.Messages(ctx, room, state.HistoryCursor)
		if err != nil {
			return nil, err
		}
		sort.SliceStable(page.Items, func(a, b int) bool { return page.Items[a].Created.Before(page.Items[b].Created) })
		items = page.Items
		reachedEnd = len(items) == 0 || (len(items) < historyPageLimit && page.Next == "")
		c.recordPickerAnswers(room, state, items)
		c.rememberMessages(room, items)
	}
	if step != nil {
		step.usedCache = usedCache
	}
	if len(items) == 0 {
		lastTS := state.Linked
		if params.AnchorMessage != nil && !params.AnchorMessage.Timestamp.IsZero() {
			lastTS = params.AnchorMessage.Timestamp
		}
		return &bridgev2.FetchMessagesResponse{
			Forward:                 true,
			MarkRead:                true,
			AggressiveDeduplication: true,
			CompleteCallback: func() {
				if err := c.saveForwardCursor(state, state.HistoryCursor, lastTS, true); err != nil {
					if step != nil {
						step.err = err
					}
					return
				}
				c.clearHistoryCache(room)
				if step != nil {
					step.completed = true
				}
			},
		}, nil
	}
	batch, err := c.convertBackfillItems(ctx, api, state, params.Portal, items, true, params.AnchorMessage)
	if err != nil {
		return nil, err
	}
	last := items[len(items)-1]
	return &bridgev2.FetchMessagesResponse{
		Messages:                batch.messages,
		Forward:                 true,
		MarkRead:                true,
		AggressiveDeduplication: true,
		CompleteCallback: func() {
			c.finishBackfillBatch(room, batch)
			if usedCache {
				c.popCachedForwardPage(room, last.ID)
			}
			if err := c.saveForwardCursor(state, last.ID, last.Created, reachedEnd); err != nil {
				if step != nil {
					step.err = err
				}
				return
			}
			if reachedEnd {
				c.clearHistoryCache(room)
			}
			if step != nil {
				step.completed = true
			}
		},
	}, nil
}

func (c *Client) fetchBackwardMessages(ctx context.Context, api *chatgpt.Client, state *RoomState, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	if state.HistoryForward {
		return &bridgev2.FetchMessagesResponse{Forward: false, MarkRead: true, HasMore: false}, nil
	}
	room := state.Profile.Room
	limit := params.Count
	if limit <= 0 || limit > historyPageLimit {
		limit = historyPageLimit
	}
	before := string(params.Cursor)
	if before == "" && params.AnchorMessage != nil {
		if isTaskItem(params.AnchorMessage.ID) && params.AnchorMessage.ThreadRoot != "" {
			before = string(params.AnchorMessage.ThreadRoot)
		} else {
			before = string(params.AnchorMessage.ID)
		}
	}
	seen := make(map[string]bool)
	for attempt := 0; attempt < maxEmptyBackwardPages; attempt++ {
		if seen[before] {
			return nil, errors.New("provider backward pagination repeated")
		}
		seen[before] = true
		page, err := api.MessagesBefore(ctx, room, before, limit)
		if err != nil {
			return nil, err
		}
		if len(page.Items) == 0 {
			c.clearHistoryCache(room)
			return &bridgev2.FetchMessagesResponse{Forward: false, MarkRead: true, HasMore: false, AggressiveDeduplication: true}, nil
		}
		sort.SliceStable(page.Items, func(a, b int) bool { return page.Items[a].Created.Before(page.Items[b].Created) })
		c.recordPickerAnswers(room, state, page.Items)
		c.rememberMessages(room, page.Items)
		oldestID := page.Items[0].ID
		hasMore := len(page.Items) >= limit
		batch, err := c.convertBackfillItems(ctx, api, state, params.Portal, page.Items, false, params.AnchorMessage)
		if err != nil {
			return nil, err
		}
		if len(batch.messages) > 0 || !hasMore {
			return &bridgev2.FetchMessagesResponse{
				Messages:                batch.messages,
				Cursor:                  networkid.PaginationCursor(oldestID),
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
		before = oldestID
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
		err       error
	}
	results := make([]itemResult, len(items))
	workCtx, cancelWork := context.WithCancel(ctx)
	defer cancelWork()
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
				continue
			}
			sender, intent = dotSender, dotIntent
		} else if raw.Sender == state.HumanMember {
			if !humanOK {
				continue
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
				results[idx].err = workCtx.Err()
				return
			}
			msgs, tasks, unsettled, err := c.convertBackfillMessage(workCtx, api, state, portal, intent, sender, m, batchByID, forward, anchor, batchMaxMainTS)
			if err != nil {
				cancelWork()
			}
			results[idx] = itemResult{messages: msgs, taskItems: tasks, unsettled: unsettled, msgID: m.ID, err: err}
		}(i, raw, sender, intent)
	}
	wg.Wait()
	out := &backfilledBatchMeta{}
	for _, res := range results {
		if res.err != nil {
			return nil, res.err
		}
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
	taskMessages, taskRecords, unsettled, err := c.loadBackfillThreads(ctx, api, state, portal, &m, forward, anchor, batchMaxMainTS)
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
	msgs := make([]*bridgev2.BackfillMessage, 0, 1+len(taskMessages))
	msgs = append(msgs, mainMsg)
	for _, taskMsg := range taskMessages {
		if taskMsg.Timestamp.Before(ts) {
			taskMsg.Timestamp = ts
		}
		msgs = append(msgs, taskMsg)
	}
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
			var httpErr *chatgpt.HTTPError
			if ctx.Err() != nil || isTransportError(err) || errors.As(err, &httpErr) && (httpErr.Status == http.StatusUnauthorized || httpErr.Status == http.StatusTooManyRequests || httpErr.Status >= 500 || httpErr.Challenge) {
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
				var httpErr *chatgpt.HTTPError
				if ctx.Err() != nil || isTransportError(err) || errors.As(err, &httpErr) && (httpErr.Status == http.StatusUnauthorized || httpErr.Status == http.StatusTooManyRequests || httpErr.Status >= 500 || httpErr.Challenge) {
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

func (c *Client) loadBackfillThreads(
	ctx context.Context,
	api *chatgpt.Client,
	state *RoomState,
	portal *bridgev2.Portal,
	m *chatgpt.Message,
	forward bool,
	anchor *database.Message,
	batchMaxMainTS time.Time,
) ([]*bridgev2.BackfillMessage, []backfilledTaskItem, bool, error) {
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
		return nil, nil, false, nil
	}
	m.Threads = make(map[string]*chatgpt.ThreadStatus, len(threadIDs))
	cardID := networkid.MessageID(m.ID)
	cardPartID := firstIncomingPartID(*m)
	cardMXID := portal.Bridge.Matrix.GenerateDeterministicEventID(portal.MXID, portal.PortalKey, cardID, cardPartID)
	prevMXID := cardMXID
	bridgedItems := make(map[networkid.MessageID]bool)
	var taskMsgs []*bridgev2.BackfillMessage
	var taskRecords []backfilledTaskItem
	for _, threadID := range threadIDs {
		request := *m
		request.Content.Attachments = slices.Clone(m.Content.Attachments)
		raw, _ := json.Marshal(incomingAttachment{Type: "thread", ThreadID: threadID})
		request.Content.Attachments = append(request.Content.Attachments, raw)
		status, err := api.Thread(ctx, state.Profile.Room, request, threadID)
		if err != nil {
			var httpErr *chatgpt.HTTPError
			if ctx.Err() != nil || isTransportError(err) || errors.As(err, &httpErr) && (httpErr.Status == http.StatusUnauthorized || httpErr.Status == http.StatusTooManyRequests || httpErr.Status >= 500 || httpErr.Challenge) {
				return nil, nil, false, err
			}
			m.Threads[threadID] = &chatgpt.ThreadStatus{ID: threadID, Status: "unavailable"}
			continue
		}
		m.Threads[threadID] = status
		turns, err := api.TaskTurns(ctx, state.Profile.Room, request, threadID, func(string) bool { return false })
		if err != nil {
			var httpErr *chatgpt.HTTPError
			if ctx.Err() != nil || isTransportError(err) || errors.As(err, &httpErr) && (httpErr.Status == http.StatusUnauthorized || httpErr.Status == http.StatusTooManyRequests || httpErr.Status >= 500 || httpErr.Challenge) {
				return nil, nil, false, err
			}
			c.login.Log.Warn().Err(err).Str("task_id", threadID).Msg("Could not backfill ChatGPT task replies")
			continue
		}
		for _, turn := range turns {
			for _, item := range turn.Items {
				itemID := taskItemID(threadID, item.ID)
				if bridgedItems[itemID] {
					continue
				}
				bridgedItems[itemID] = true
				itemSender := bridgev2.EventSender{Sender: c.dotID(state)}
				if item.FromUser {
					itemSender = bridgev2.EventSender{Sender: c.GetUserID(), SenderLogin: c.login.ID, IsFromMe: true}
				}
				ts := item.Timestamp
				if ts.IsZero() || ts.Before(m.Created) {
					ts = m.Created
				}
				if forward && !batchMaxMainTS.IsZero() && ts.After(batchMaxMainTS) {
					ts = batchMaxMainTS
				}
				ts = clampBackfillTimestamp(ts, forward, anchor)
				content := renderText(item.Text)
				content.GetRelatesTo().SetThread(cardMXID, prevMXID)
				itemMXID := portal.Bridge.Matrix.GenerateDeterministicEventID(portal.MXID, portal.PortalKey, itemID, "")
				prevMXID = itemMXID
				taskMsgs = append(taskMsgs, &bridgev2.BackfillMessage{
					ConvertedMessage: &bridgev2.ConvertedMessage{
						Parts: []*bridgev2.ConvertedMessagePart{{Type: event.EventMessage, Content: content, DBMetadata: &MessageMetadata{}}},
					},
					Sender:    itemSender,
					ID:        itemID,
					Timestamp: ts,
				})
				taskRecords = append(taskRecords, backfilledTaskItem{id: itemID, threadRoot: cardID})
			}
		}
	}
	return taskMsgs, taskRecords, !threadsSettled(m.Threads), nil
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
			var httpErr *chatgpt.HTTPError
			if errors.Is(err, chatgpt.ErrMessageNotFound) || errors.As(err, &httpErr) && httpErr.Status == http.StatusNotFound {
				converted.ReplyTo = nil
				return nil
			}
			return err
		}
		target = *fetched
		c.rememberMessages(state.Profile.Room, []chatgpt.Message{target})
	}
	if target.Deleted != nil {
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

func (c *Client) pushHistoryPage(room string, items []chatgpt.Message) {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	if c.historyCache == nil {
		c.historyCache = make(map[string]*roomHistoryCache)
	}
	cache := c.historyCache[room]
	if cache == nil {
		cache = &roomHistoryCache{}
		c.historyCache[room] = cache
	}
	cache.pages = append(cache.pages, slices.Clone(items))
	if len(cache.pages) > maxCachedHistoryPages {
		cache.pages = cache.pages[len(cache.pages)-maxCachedHistoryPages:]
	}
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

func (c *Client) clearHistoryCache(room string) {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	delete(c.historyCache, room)
	delete(c.pickerAnswers, room)
	delete(c.messageCache, room)
}
