package chatgpt

import (
	"context"
	"encoding/json"
	"errors"
	"html"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

type ThreadStatus struct {
	ID        string `json:"id"`
	Title     string `json:"title"`
	Status    string `json:"status"`
	TurnID    string `json:"turn_id,omitempty"`
	StartedAt int64  `json:"started_at,omitempty"`
	UpdatedAt int64  `json:"updated_at,omitempty"`
}

func isTerminalTurnStatus(status string) bool {
	return status == "completed" || status == "failed" || status == "interrupted"
}

func (t *ThreadStatus) Terminal() bool {
	return t != nil && isTerminalTurnStatus(t.Status)
}

const taskOrigin = "https://codex-cloud-backend.chatgpt.com"

func (c *Client) checkTaskRef(room string, message Message, threadID string) error {
	c.mu.RLock()
	verified := c.rooms[room]
	c.mu.RUnlock()
	found := false
	for _, raw := range message.Content.Attachments {
		var ref struct {
			Type string `json:"type"`
			ID   string `json:"thread_id"`
		}
		if json.Unmarshal(raw, &ref) == nil && ref.Type == "thread" && ref.ID == threadID {
			found = true
		}
	}
	if !verified || message.Deleted != nil || message.ID == "" || threadID == "" || !found {
		return errors.New("refusing task without a verified Dot room attachment")
	}
	return nil
}

func (c *Client) Thread(ctx context.Context, room string, message Message, threadID string) (*ThreadStatus, error) {
	if err := c.checkTaskRef(room, message, threadID); err != nil {
		return nil, err
	}
	var metadata struct {
		Thread struct {
			ID        string `json:"id"`
			Name      string `json:"name"`
			UpdatedAt int64  `json:"updatedAt"`
			Status    struct {
				Type        string            `json:"type"`
				ActiveFlags []json.RawMessage `json:"activeFlags"`
			} `json:"status"`
		} `json:"thread"`
	}
	if err := c.doAt(ctx, taskOrigin, "GET", "/v1/threads/"+url.PathEscape(threadID), nil, &metadata); err != nil {
		return nil, err
	}
	if metadata.Thread.ID != threadID || metadata.Thread.Status.Type == "" {
		return nil, errors.New("ChatGPT task response has no matching identity or status")
	}
	var turns struct {
		Data []struct {
			ID        string `json:"id"`
			Status    string `json:"status"`
			StartedAt int64  `json:"startedAt"`
		} `json:"data"`
	}
	if err := c.doAt(ctx, taskOrigin, "GET", "/v2/threads/"+url.PathEscape(threadID)+"/turns?limit=1&sortDirection=desc&itemsView=notLoaded", nil, &turns); err != nil {
		return nil, err
	}
	result := &ThreadStatus{ID: threadID, Title: strings.TrimSpace(metadata.Thread.Name), UpdatedAt: metadata.Thread.UpdatedAt, Status: "thinking"}
	if len(turns.Data) > 0 {
		result.TurnID = turns.Data[0].ID
		result.StartedAt = turns.Data[0].StartedAt
		result.Status = turns.Data[0].Status
	}
	switch metadata.Thread.Status.Type {
	case "systemError":
		result.Status = "failed"
	case "active":
		result.Status = "inProgress"
		if len(metadata.Thread.Status.ActiveFlags) > 0 {
			result.Status = "needsInput"
		}
	}
	switch result.Status {
	case "thinking", "inProgress", "needsInput", "completed", "failed", "interrupted":
		return result, nil
	default:
		return nil, errors.New("ChatGPT returned an unknown task turn state")
	}
}

type TaskItem struct {
	ID        string
	FromUser  bool
	Text      string
	Timestamp time.Time
}

type TaskTurn struct {
	ID       string
	Finished bool
	Items    []TaskItem
}

type TaskTurnError struct {
	TurnID   string
	Finished bool
	Err      error
}

func (e *TaskTurnError) Error() string {
	return e.Err.Error()
}

func (e *TaskTurnError) Unwrap() error {
	return e.Err
}

const (
	maxTaskTurns       = 20
	maxTaskPromptPages = 5
	maxTaskAnswerPages = 10
	taskItemsPageSize  = 5
)

type taskTurnMeta struct {
	ID          string `json:"id"`
	Status      string `json:"status"`
	StartedAt   int64  `json:"startedAt"`
	CompletedAt int64  `json:"completedAt"`
}

func (c *Client) TaskTurns(ctx context.Context, room string, message Message, threadID string, known func(turnID string) bool) ([]TaskTurn, error) {
	if err := c.checkTaskRef(room, message, threadID); err != nil {
		return nil, err
	}
	metaTurns, err := c.listTaskTurnMeta(ctx, threadID, known)
	if err != nil {
		return nil, err
	}
	if len(metaTurns) == 0 {
		return nil, nil
	}
	turns := make([]TaskTurn, 0, len(metaTurns))
	for _, meta := range metaTurns {
		if meta.ID == "" {
			continue
		}
		finished := isTerminalTurnStatus(meta.Status)
		items, err := c.taskTurnItemsPaginated(ctx, threadID, meta, finished)
		if err != nil {
			if ctx.Err() != nil {
				return turns, err
			}
			return turns, &TaskTurnError{TurnID: meta.ID, Finished: finished, Err: err}
		}
		turns = append(turns, TaskTurn{ID: meta.ID, Finished: finished, Items: items})
	}
	return turns, nil
}

func (c *Client) listTaskTurnMeta(ctx context.Context, threadID string, known func(turnID string) bool) ([]taskTurnMeta, error) {
	var turns []taskTurnMeta
	cursor := ""
	seen := make(map[string]bool)
	for len(turns) < maxTaskTurns {
		query := url.Values{
			"limit":         {strconv.Itoa(maxTaskTurns)},
			"sortDirection": {"desc"},
			"itemsView":     {"notLoaded"},
		}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		var page struct {
			Data       []taskTurnMeta `json:"data"`
			NextCursor string         `json:"nextCursor"`
		}
		if err := c.doAt(ctx, taskOrigin, "GET", "/v2/threads/"+url.PathEscape(threadID)+"/turns?"+query.Encode(), nil, &page); err != nil {
			return nil, err
		}
		stop := false
		for _, t := range page.Data {
			if t.ID != "" && isTerminalTurnStatus(t.Status) && known(t.ID) {
				stop = true
				break
			}
			turns = append(turns, t)
			if len(turns) >= maxTaskTurns {
				stop = true
				break
			}
		}
		if stop || page.NextCursor == "" || seen[page.NextCursor] {
			break
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	slices.Reverse(turns)
	return turns, nil
}

func (c *Client) fetchTaskItemsPage(ctx context.Context, threadID, turnID, direction, cursor string, limit int) (taskTurnItemsPage, error) {
	query := url.Values{
		"limit":         {strconv.Itoa(limit)},
		"sortDirection": {direction},
	}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	var page taskTurnItemsPage
	path := "/v2/threads/" + url.PathEscape(threadID) + "/turns/" + url.PathEscape(turnID) + "/items?" + query.Encode()
	err := c.doAt(ctx, taskOrigin, "GET", path, nil, &page)
	return page, err
}

func shouldShrinkItemsPage(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	var schemaErr *SchemaError
	return errors.As(err, &schemaErr) && schemaErr.Truncated || errors.Is(err, ErrTransport)
}

func (c *Client) fetchTaskItemsPageAdaptive(ctx context.Context, threadID, turnID, direction, cursor string, limit int) (taskTurnItemsPage, int, error) {
	page, err := c.fetchTaskItemsPage(ctx, threadID, turnID, direction, cursor, limit)
	if err != nil && limit > 1 && shouldShrinkItemsPage(ctx, err) {
		page, err = c.fetchTaskItemsPage(ctx, threadID, turnID, direction, cursor, 1)
		return page, 1, err
	}
	return page, limit, err
}

func (c *Client) scanTaskItems(ctx context.Context, threadID, turnID, direction string, maxPages int, visit func(taskTurnItemEntry) bool) (bool, error) {
	cursor := ""
	seen := make(map[string]bool)
	stepLimit := taskItemsPageSize
	for pageNum := 0; pageNum < maxPages; pageNum++ {
		limit := stepLimit
		if pageNum == 0 {
			limit = 1
		}
		page, usedLimit, err := c.fetchTaskItemsPageAdaptive(ctx, threadID, turnID, direction, cursor, limit)
		if err != nil {
			return false, err
		}
		if pageNum > 0 && usedLimit < stepLimit {
			stepLimit = usedLimit
		}
		stop := false
		for _, entry := range page.Data {
			if entry.TurnID != "" && entry.TurnID != turnID {
				continue
			}
			if visit(entry) {
				stop = true
			}
		}
		if page.NextCursor == "" {
			return true, nil
		}
		if stop || seen[page.NextCursor] {
			return false, nil
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	return false, nil
}

func (c *Client) taskTurnItemsPaginated(ctx context.Context, threadID string, meta taskTurnMeta, finished bool) ([]TaskItem, error) {
	var prompt, answer *TaskItem
	sawStart := false
	if finished {
		var earliestPrompt *TaskItem
		answerFinal := false
		var err error
		sawStart, err = c.scanTaskItems(ctx, threadID, meta.ID, "desc", maxTaskAnswerPages, func(entry taskTurnItemEntry) bool {
			if !answerFinal {
				if cand, isFinal, ok := extractAnswerItem(entry.Item, entry.StartedAtMs, entry.CompletedAtMs, meta.CompletedAt); ok {
					if answer == nil || isFinal {
						answer = &cand
					}
					if isFinal {
						answerFinal = true
					}
				}
			}
			if cand, ok := extractPromptItem(entry.Item, entry.StartedAtMs, entry.CompletedAtMs, meta.StartedAt); ok {
				earliestPrompt = &cand
			}
			return answerFinal
		})
		if err != nil {
			return nil, err
		}
		if sawStart {
			prompt = earliestPrompt
		}
	}
	if !sawStart {
		_, err := c.scanTaskItems(ctx, threadID, meta.ID, "asc", maxTaskPromptPages, func(entry taskTurnItemEntry) bool {
			if prompt != nil {
				return true
			}
			if cand, ok := extractPromptItem(entry.Item, entry.StartedAtMs, entry.CompletedAtMs, meta.StartedAt); ok {
				prompt = &cand
				return true
			}
			return false
		})
		if err != nil {
			return nil, err
		}
	}
	var items []TaskItem
	for _, item := range []*TaskItem{prompt, answer} {
		if item != nil {
			items = append(items, *item)
		}
	}
	return items, nil
}

type taskTurnItemsPage struct {
	Data       []taskTurnItemEntry
	NextCursor string
}

type taskTurnItemEntry struct {
	TurnID        string
	Item          taskTurnItem
	StartedAtMs   int64
	CompletedAtMs int64
}

type taskTurnItemContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type taskTurnItem struct {
	Type          string
	ID            string
	Name          string
	Namespace     string
	Output        string
	Text          string
	Phase         string
	Content       []taskTurnItemContent
	StartedAtMs   int64
	CompletedAtMs int64
}

func (item *taskTurnItem) bridged() bool {
	switch item.Type {
	case "userMessage", "agentMessage":
		return true
	case "functionCallOutput":
		return item.Namespace == "cloud_threads" && item.Name == "send_message"
	}
	return false
}

func (item *taskTurnItem) decodeJSONStream(dec *json.Decoder) error {
	return decodeJSONObject(dec, func(key string) error {
		var err error
		switch key {
		case "type":
			err = dec.Decode(&item.Type)
		case "id":
			err = dec.Decode(&item.ID)
		case "name":
			err = dec.Decode(&item.Name)
		case "namespace":
			err = dec.Decode(&item.Namespace)
		case "output":
			if item.Type != "" && item.Type != "functionCallOutput" ||
				item.Namespace != "" && item.Namespace != "cloud_threads" ||
				item.Name != "" && item.Name != "send_message" {
				return skipJSONValue(dec)
			}
			err = dec.Decode(&item.Output)
		case "text":
			if item.Type != "" && item.Type != "agentMessage" {
				return skipJSONValue(dec)
			}
			err = dec.Decode(&item.Text)
		case "phase":
			err = dec.Decode(&item.Phase)
		case "content":
			if item.Type != "" && item.Type != "userMessage" {
				return skipJSONValue(dec)
			}
			err = dec.Decode(&item.Content)
		case "startedAtMs":
			err = dec.Decode(&item.StartedAtMs)
		case "completedAtMs":
			err = dec.Decode(&item.CompletedAtMs)
		default:
			return skipJSONValue(dec)
		}
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) {
			return nil
		}
		return err
	})
}

func (e *taskTurnItemEntry) decodeJSONStream(dec *json.Decoder) error {
	return decodeJSONObject(dec, func(key string) error {
		var err error
		switch key {
		case "turnId":
			err = dec.Decode(&e.TurnID)
		case "startedAtMs":
			err = dec.Decode(&e.StartedAtMs)
		case "completedAtMs":
			err = dec.Decode(&e.CompletedAtMs)
		case "item":
			return e.Item.decodeJSONStream(dec)
		default:
			return skipJSONValue(dec)
		}
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) {
			return nil
		}
		return err
	})
}

func (p *taskTurnItemsPage) decodeJSONStream(dec *json.Decoder) error {
	return decodeJSONObject(dec, func(key string) error {
		switch key {
		case "data":
			return decodeJSONArray(dec, func() error {
				var entry taskTurnItemEntry
				if err := entry.decodeJSONStream(dec); err != nil {
					return err
				}
				if entry.Item.bridged() {
					p.Data = append(p.Data, entry)
				}
				return nil
			})
		case "nextCursor":
			return dec.Decode(&p.NextCursor)
		default:
			return skipJSONValue(dec)
		}
	})
}

func itemTimestamp(itemStartMs, itemEndMs, entryStartMs, entryEndMs, fallbackSec int64) time.Time {
	if ms := max(itemEndMs, itemStartMs); ms > 0 {
		return time.UnixMilli(ms)
	}
	if ms := max(entryEndMs, entryStartMs); ms > 0 {
		return time.UnixMilli(ms)
	}
	if fallbackSec > 0 {
		return time.Unix(fallbackSec, 0)
	}
	return time.Time{}
}

func extractPromptItem(item taskTurnItem, entryStartMs, entryEndMs, turnStartedAt int64) (TaskItem, bool) {
	if item.ID == "" {
		return TaskItem{}, false
	}
	var text string
	switch {
	case item.Type == "functionCallOutput" && item.Namespace == "cloud_threads" && item.Name == "send_message":
		text = delegationInput(item.Output)
	case item.Type == "userMessage":
		var parts []string
		for _, part := range item.Content {
			if (part.Type == "text" || part.Type == "inputText") && strings.TrimSpace(part.Text) != "" {
				parts = append(parts, part.Text)
			}
		}
		text = strings.Join(parts, "\n")
	default:
		return TaskItem{}, false
	}
	if strings.TrimSpace(text) == "" {
		return TaskItem{}, false
	}
	return TaskItem{
		ID:        item.ID,
		FromUser:  true,
		Text:      text,
		Timestamp: itemTimestamp(item.StartedAtMs, item.CompletedAtMs, entryStartMs, entryEndMs, turnStartedAt),
	}, true
}

func extractAnswerItem(item taskTurnItem, entryStartMs, entryEndMs, turnCompletedAt int64) (TaskItem, bool, bool) {
	if item.ID == "" || item.Type != "agentMessage" || strings.TrimSpace(item.Text) == "" {
		return TaskItem{}, false, false
	}
	return TaskItem{
		ID:        item.ID,
		Text:      item.Text,
		Timestamp: itemTimestamp(item.StartedAtMs, item.CompletedAtMs, entryStartMs, entryEndMs, turnCompletedAt),
	}, item.Phase == "final_answer", true
}

func delegationInput(output string) string {
	start := strings.Index(output, "<input>")
	end := strings.LastIndex(output, "</input>")
	if start < 0 || end < start {
		return ""
	}
	return html.UnescapeString(strings.TrimSpace(output[start+len("<input>") : end]))
}
