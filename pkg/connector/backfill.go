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
	if api == nil || runCtx == nil || runCtx.Err() != nil || !c.IsLoggedIn() || state == nil {
		return nil, errors.New("ChatGPT connection is not ready for backfill")
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(runCtx, cancel)
	defer func() { stop(); cancel() }()
	if runCtx.Err() != nil {
		cancel()
	}
	return c.fetchHistoryPage(ctx, api, state, params)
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
		sort.SliceStable(page.Items, func(a, b int) bool { return page.Items[a].Created.Before(page.Items[b].Created) })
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
			return &bridgev2.FetchMessagesResponse{
				Forward:                 params.Forward,
				MarkRead:                true,
				UpdateBackfillTask:      updateTask,
				HasMore:                 false,
				AggressiveDeduplication: true,
			}, nil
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
		batch, err := c.convertBackfillItems(ctx, api, state, params.Portal, items, params.AnchorMessage)
		if err != nil {
			return nil, err
		}
		if len(batch.messages) > 0 || !hasMore {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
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
					}
				},
			}, nil
		}
		before = nextBefore
	}
	return &bridgev2.FetchMessagesResponse{
		Cursor:                  networkid.PaginationCursor(before),
		HasMore:                 true,
		Forward:                 params.Forward,
		MarkRead:                true,
		UpdateBackfillTask:      updateTask,
		AggressiveDeduplication: true,
	}, nil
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
			var httpErr *chatgpt.HTTPError
			if !errors.As(err, &httpErr) || httpErr.Challenge || (httpErr.Status != http.StatusNotFound && httpErr.Status != http.StatusGone && httpErr.Status != http.StatusBadRequest) {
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
	delete(c.pickerAnswers, room)
	delete(c.messageCache, room)
}
