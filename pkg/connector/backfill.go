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
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const (
	historyPageLimit      = 32
	maxCachedMessages     = 2048
	maxEmptyBackwardPages = 10
	backfillConcurrency   = 4
	minBackfillAPIWait    = 10 * time.Second
)

type backfilledTaskItem struct {
	id         networkid.MessageID
	mxid       id.EventID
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

type cursorHistory struct {
	lastBatch map[string]bool
	visited   map[string]bool
}

var _ bridgev2.BackfillingNetworkAPI = (*Client)(nil)

func (c *Client) backfillEnabled() bool {
	return c.connector != nil && c.connector.bridge != nil && c.connector.bridge.Config.Backfill.Enabled
}

func (c *Client) resumeInterruptedBackfill(ctx context.Context, key networkid.PortalKey) {
	cutoff := c.connector.startedAt
	c.mu.RLock()
	if c.connectedAt.After(cutoff) {
		cutoff = c.connectedAt
	}
	c.mu.RUnlock()
	now := time.Now().UnixNano()
	_, err := c.connector.bridge.DB.BackfillTask.GetDB().Exec(
		ctx,
		`UPDATE backfill_task SET next_dispatch_min_ts=$1 WHERE bridge_id=$2 AND portal_id=$3 AND portal_receiver=$4 AND user_login_id=$5 AND is_done=false AND queue_done=false AND dispatched_at IS NOT NULL AND dispatched_at<$6 AND completed_at IS NULL AND next_dispatch_min_ts>$1`,
		now, c.connector.bridge.ID, key.ID, key.Receiver, c.login.ID, cutoff.UnixNano(),
	)
	if err != nil {
		c.login.Log.Warn().Err(err).Object("portal_key", key).Msg("Could not resume interrupted backfill task")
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

func (c *Client) FetchMessages(ctx context.Context, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	if params.Portal == nil || params.Portal.Receiver != c.login.ID || params.ThreadRoot != "" {
		return nil, errors.New("backfill request does not match this Dot conversation")
	}
	if params.Forward && params.AnchorMessage != nil {
		return nil, nil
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
	if api == nil || runCtx == nil || runCtx.Err() != nil || !c.IsLoggedIn() {
		return nil, errors.New("ChatGPT connection is not ready for backfill")
	}
	if state == nil {
		return nil, nil
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(runCtx, cancel)
	defer func() { stop(); cancel() }()
	if runCtx.Err() != nil {
		cancel()
	}
	resp, err := c.fetchHistoryPage(ctx, api, state, params)
	if err != nil {
		c.handleBackfillAuthError(err)
		return nil, err
	}
	return resp, nil
}

func (c *Client) handleBackfillAuthError(err error) {
	var renewalErr *chatgpt.RenewalError
	var httpErr *chatgpt.HTTPError
	if errors.As(err, &renewalErr) || (errors.As(err, &httpErr) && (httpErr.Status == http.StatusUnauthorized || (httpErr.Status == http.StatusPaymentRequired && httpErr.Code == "deactivated_workspace"))) {
		c.state(err)
	}
}

func (c *Client) fetchHistoryPage(ctx context.Context, api *chatgpt.Client, state *RoomState, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	c.mu.RLock()
	baseline := state.Baseline
	linked := state.Linked
	c.mu.RUnlock()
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
	updateTask := params.Forward && params.AnchorMessage == nil
	if params.Cursor != "" && c.hasCompletedBackfillCursor(room, before) {
		c.clearHistoryCache(room)
		return &bridgev2.FetchMessagesResponse{
			Forward:                 params.Forward,
			MarkRead:                true,
			UpdateBackfillTask:      updateTask,
			HasMore:                 false,
			AggressiveDeduplication: true,
		}, nil
	}
	seen := make(map[string]bool)
	var visitedCursors []string
	for attempt := 0; attempt < maxEmptyBackwardPages; attempt++ {
		if seen[before] {
			return nil, errors.New("provider backward pagination repeated")
		}
		if !includeBaseline && c.hasCompletedBackfillCursor(room, before) {
			c.clearHistoryCache(room)
			return &bridgev2.FetchMessagesResponse{
				Forward:                 params.Forward,
				MarkRead:                true,
				UpdateBackfillTask:      updateTask,
				HasMore:                 false,
				AggressiveDeduplication: true,
			}, nil
		}
		seen[before] = true
		var baselineMsg *chatgpt.Message
		if includeBaseline {
			includeBaseline = false
			fetched, err := api.Message(ctx, room, baseline)
			if err != nil && shouldAbortBackfillOnError(ctx, err) {
				return nil, err
			}
			if err == nil && fetched != nil {
				baselineMsg = fetched
			}
		}
		baselineOnly := baselineMsg != nil && limit == 1 && isBridgeableHistoryMessage(state, *baselineMsg)
		pageLimit := limit
		if baselineMsg != nil && pageLimit > 1 {
			pageLimit = limit - 1
		}
		page, err := api.MessagesBefore(ctx, room, before, pageLimit)
		if err != nil {
			return nil, err
		}
		orderHistoryMessages(page.Items)
		var items []chatgpt.Message
		var hasMore bool
		var nextBefore string
		var ok bool
		if baselineOnly {
			items = []chatgpt.Message{*baselineMsg}
			hasMore = len(page.Items) > 0 || page.Prev != ""
			nextBefore = baselineMsg.ID
			ok = nextBefore != ""
		} else {
			items = slices.Clone(page.Items)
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
				return &bridgev2.FetchMessagesResponse{
					Forward:                 params.Forward,
					MarkRead:                true,
					UpdateBackfillTask:      updateTask,
					HasMore:                 false,
					AggressiveDeduplication: true,
				}, nil
			}
			orderHistoryMessages(items)
			hasMore = len(page.Items) >= pageLimit || page.Prev != ""
			nextBefore, ok = backwardPageCursor(page)
			if !ok && baselineMsg != nil {
				nextBefore = baselineMsg.ID
				ok = nextBefore != ""
			}
			if hasMore && (!ok || nextBefore == before) {
				return nil, errors.New("provider backward pagination did not advance")
			}
			if before != "" {
				visitedCursors = append(visitedCursors, before)
			}
		}
		c.recordPickerAnswers(room, state, items)
		c.rememberMessages(room, items)
		if params.AnchorMessage == nil && !linked.IsZero() {
			filtered := items[:0]
			for _, item := range items {
				if item.ID == baseline || !item.Created.After(linked) {
					filtered = append(filtered, item)
				}
			}
			items = filtered
		}
		batch, err := c.convertBackfillItems(ctx, api, state, params.Portal, items, params.AnchorMessage)
		if err != nil {
			return nil, err
		}
		if len(batch.messages) > 0 || !hasMore {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			cursors := slices.Clone(visitedCursors)
			return &bridgev2.FetchMessagesResponse{
				Messages:                batch.messages,
				Cursor:                  networkid.PaginationCursor(nextBefore),
				HasMore:                 hasMore,
				Forward:                 params.Forward,
				MarkRead:                true,
				UpdateBackfillTask:      updateTask,
				AggressiveDeduplication: true,
				CompleteCallback: func() {
					c.finishBackfillBatch(room, batch)
					if !hasMore {
						c.clearHistoryCache(room)
					} else {
						c.markCompletedBackfillCursors(room, cursors)
					}
				},
			}, nil
		}
		before = nextBefore
	}
	cursors := slices.Clone(visitedCursors)
	return &bridgev2.FetchMessagesResponse{
		Cursor:                  networkid.PaginationCursor(before),
		HasMore:                 true,
		Forward:                 params.Forward,
		MarkRead:                true,
		UpdateBackfillTask:      updateTask,
		AggressiveDeduplication: true,
		CompleteCallback: func() {
			c.markCompletedBackfillCursors(room, cursors)
		},
	}, nil
}

func orderHistoryMessages(items []chatgpt.Message) {
	if len(items) < 2 {
		return
	}
	if items[0].Created.After(items[len(items)-1].Created) {
		slices.Reverse(items)
	}
	sort.SliceStable(items, func(a, b int) bool {
		return items[a].Created.Before(items[b].Created)
	})
	for start := 0; start < len(items); {
		end := start + 1
		for end < len(items) && items[end].Created.Equal(items[start].Created) {
			end++
		}
		if end-start > 1 {
			orderEqualTimestampRun(items[start:end])
		}
		start = end
	}
}

func orderEqualTimestampRun(run []chatgpt.Message) {
	byID := make(map[string]int, len(run))
	for i, m := range run {
		if m.ID != "" {
			byID[m.ID] = i
		}
	}
	visited := make([]uint8, len(run))
	ordered := make([]chatgpt.Message, 0, len(run))
	var visit func(int)
	visit = func(i int) {
		if visited[i] != 0 {
			return
		}
		visited[i] = 1
		target := ""
		if run[i].ReplyTo != nil && run[i].ReplyTo.MessageID != "" {
			target = run[i].ReplyTo.MessageID
		} else if run[i].ReplyRootMessageID != "" {
			target = run[i].ReplyRootMessageID
		}
		if dep, ok := byID[target]; ok && dep != i {
			visit(dep)
		}
		visited[i] = 2
		ordered = append(ordered, run[i])
	}
	for i := range run {
		visit(i)
	}
	copy(run, ordered)
}

func (c *Client) convertBackfillItems(ctx context.Context, api *chatgpt.Client, state *RoomState, portal *bridgev2.Portal, items []chatgpt.Message, anchor *database.Message) (*backfilledBatchMeta, error) {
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
				recordFirstErr(errors.New("could not resolve Dot Matrix intent for history backfill"))
				break
			}
			sender, intent = dotSender, dotIntent
		} else if raw.Sender == state.HumanMember {
			if !humanOK {
				recordFirstErr(errors.New("could not resolve user Matrix intent for history backfill"))
				break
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
			msgs, tasks, unsettled, err := c.convertBackfillMessage(workCtx, api, state, portal, intent, sender, m, batchByID, anchor, batchMaxMainTS)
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
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := &backfilledBatchMeta{}
	seenMsgIDs := make(map[networkid.MessageID]bool, len(items))
	keptTaskIDs := make(map[networkid.MessageID]bool)
	for _, res := range results {
		for _, msg := range res.messages {
			if seenMsgIDs[msg.ID] {
				continue
			}
			seenMsgIDs[msg.ID] = true
			out.messages = append(out.messages, msg)
			if isTaskItem(msg.ID) {
				keptTaskIDs[msg.ID] = true
			}
		}
		for _, taskItem := range res.taskItems {
			if keptTaskIDs[taskItem.id] {
				out.taskItems = append(out.taskItems, taskItem)
				delete(keptTaskIDs, taskItem.id)
			}
		}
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
	converted, err := c.convertIncomingMessage(ctx, api, state, portal, intent, m, nil, false)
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
	ts := clampBackfillTimestamp(m.Created, anchor)
	mainMsg := &bridgev2.BackfillMessage{
		ConvertedMessage: converted,
		Sender:           sender,
		ID:               networkid.MessageID(m.ID),
		Timestamp:        ts,
		Reactions:        c.backfillReactions(state, m, ts),
	}
	taskMessages, taskRecords := c.buildBackfillTaskMessages(ctx, state, portal, m, loadedThreads, converted.ThreadRoot, ts, anchor, batchMaxMainTS)
	msgs := make([]*bridgev2.BackfillMessage, 0, 1+len(taskMessages))
	msgs = append(msgs, mainMsg)
	msgs = append(msgs, taskMessages...)
	return msgs, taskRecords, unsettled, nil
}

func clampBackfillTimestamp(ts time.Time, anchor *database.Message) time.Time {
	if anchor == nil || anchor.Timestamp.IsZero() {
		return ts
	}
	if ts.After(anchor.Timestamp) {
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
		if known && (selected < 0 || selected >= len(picker.Options)) {
			selected = -1
		}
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
		var allTurns []chatgpt.TaskTurn
		skipped := make(map[string]bool)
		for {
			turns, err := api.TaskTurns(ctx, state.Profile.Room, request, threadID, func(turnID string) bool { return skipped[turnID] })
			allTurns = append(allTurns, turns...)
			if err == nil {
				break
			}
			if isRetryableTaskError(ctx, err) {
				return nil, false, err
			}
			logTaskReplyError(c.login.Log.Warn(), err, threadID).Msg("Could not backfill ChatGPT task replies")
			var turnErr *chatgpt.TaskTurnError
			if !errors.As(err, &turnErr) || !turnErr.Finished || turnErr.TurnID == "" || skipped[turnErr.TurnID] {
				break
			}
			skipped[turnErr.TurnID] = true
		}
		if len(allTurns) > 0 {
			loaded = append(loaded, backfilledThread{id: threadID, turns: allTurns})
		}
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
				if existing, err := c.connector.bridge.DB.Message.GetFirstPartByID(ctx, c.login.ID, itemID); err == nil && existing != nil {
					continue
				}
				itemSender := bridgev2.EventSender{Sender: c.dotID(state)}
				if item.FromUser {
					itemSender = bridgev2.EventSender{Sender: c.GetUserID(), SenderLogin: c.login.ID, IsFromMe: true}
				}
				ts := item.Timestamp
				if ts.IsZero() || ts.Before(prevTS) {
					ts = prevTS
				}
				if anchor == nil && !batchMaxMainTS.IsZero() && ts.After(batchMaxMainTS) {
					ts = batchMaxMainTS
				}
				ts = clampBackfillTimestamp(ts, anchor)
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
					itemMXID := portal.Bridge.Matrix.GenerateDeterministicEventID(portal.MXID, portal.PortalKey, itemID, "")
					prevMXID = itemMXID
					taskRecords = append(taskRecords, backfilledTaskItem{id: itemID, mxid: itemMXID, threadRoot: rootID})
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
			if shouldAbortBackfillOnError(ctx, err) {
				return err
			}
			converted.ReplyTo = nil
			return nil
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
			if err != nil || part == nil || part.ThreadRoot != "" || (item.mxid != "" && part.MXID != item.mxid) {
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

func isBridgeableHistoryMessage(state *RoomState, m chatgpt.Message) bool {
	if m.ID == "" || m.Created.IsZero() || m.Deleted != nil {
		return false
	}
	if m.Sender != state.DotMember && m.Sender != state.HumanMember {
		return false
	}
	return hasMessageBody(m) || len(mappedAttachments(m, nil)) > 0
}

func isRetryableTaskError(ctx context.Context, err error) bool {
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

func shouldAbortBackfillOnError(ctx context.Context, err error) bool {
	if isRetryableTaskError(ctx, err) {
		return true
	}
	var schemaErr *chatgpt.SchemaError
	return errors.As(err, &schemaErr) && schemaErr.Truncated
}

func oldestValidItemID(items []chatgpt.Message) (string, bool) {
	for _, m := range items {
		if m.ID != "" && !m.Created.IsZero() {
			return m.ID, true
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

func (c *Client) recordBackfillMediaFailure(room, key string) int {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	if c.backfillMediaFails == nil {
		c.backfillMediaFails = make(map[string]map[string]int)
	}
	fails := c.backfillMediaFails[room]
	if fails == nil {
		fails = make(map[string]int)
		c.backfillMediaFails[room] = fails
	}
	if len(fails) >= maxCachedMessages && fails[key] == 0 {
		clear(fails)
	}
	fails[key]++
	return fails[key]
}

func (c *Client) backfillMediaExhausted(room, key string) bool {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	return c.backfillMediaFails[room][key] >= maxMessageAttempts
}

func (c *Client) clearBackfillMediaFailure(room, key string) {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	delete(c.backfillMediaFails[room], key)
}

func (c *Client) hasCompletedBackfillCursor(room, cursor string) bool {
	if cursor == "" {
		return false
	}
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	hist := c.backfillCursors[room]
	return hist != nil && !hist.lastBatch[cursor] && hist.visited[cursor]
}

func (c *Client) markCompletedBackfillCursors(room string, cursors []string) {
	if len(cursors) == 0 {
		return
	}
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	if c.backfillCursors == nil {
		c.backfillCursors = make(map[string]*cursorHistory)
	}
	hist := c.backfillCursors[room]
	if hist == nil {
		hist = &cursorHistory{visited: make(map[string]bool, len(cursors))}
		c.backfillCursors[room] = hist
	}
	hist.lastBatch = make(map[string]bool, len(cursors))
	for _, cursor := range cursors {
		if cursor != "" {
			hist.visited[cursor] = true
			hist.lastBatch[cursor] = true
		}
	}
}

func (c *Client) clearHistoryCache(room string) {
	c.historyMu.Lock()
	defer c.historyMu.Unlock()
	delete(c.pickerAnswers, room)
	delete(c.messageCache, room)
	delete(c.backfillMediaFails, room)
	delete(c.backfillCursors, room)
}
