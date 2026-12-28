package connector

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/beeper/chatgpt-dots/pkg/chatgpt"
	"go.mau.fi/util/shape"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type incomingAttachment struct {
	Type         string           `json:"type"`
	FileID       string           `json:"file_id"`
	AttachmentID string           `json:"attachment_id"`
	ThreadID     string           `json:"thread_id"`
	PartID       networkid.PartID `json:"-"`
}

type linkAttachment struct {
	Type           string          `json:"type"`
	URL            string          `json:"url"`
	Title          string          `json:"title"`
	Description    string          `json:"description"`
	ThumbnailURL   string          `json:"thumbnail_url"`
	ConversationID string          `json:"conversation_id"`
	AutomationID   string          `json:"automation_id"`
	Site           json.RawMessage `json:"site"`
}

func (c *Client) linkPreviews(ctx context.Context, api *chatgpt.Client, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, m chatgpt.Message) []*event.BeeperLinkPreview {
	var previews []*event.BeeperLinkPreview
	seen := make(map[string]bool)
	for _, raw := range m.Content.Attachments {
		var link linkAttachment
		if json.Unmarshal(raw, &link) != nil || link.Type != "link" || link.ConversationID != "" || link.AutomationID != "" || len(link.Site) > 0 && string(link.Site) != "null" || seen[link.URL] {
			continue
		}
		u, err := url.Parse(link.URL)
		title := strings.TrimSpace(link.Title)
		if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Host == "" || title == "" {
			continue
		}
		seen[link.URL] = true
		preview := &event.BeeperLinkPreview{MatchedURL: link.URL, LinkPreview: event.LinkPreview{CanonicalURL: link.URL, Title: title, Description: strings.TrimSpace(link.Description)}}
		if link.ThumbnailURL != "" && api != nil {
			image, err := api.LinkThumbnail(ctx, link.ThumbnailURL)
			if err == nil {
				preview.ImageURL, preview.ImageEncryption, err = intent.UploadMedia(ctx, portal.MXID, image.Data, "", image.MIME)
			}
			if err != nil {
				c.login.Log.Warn().Err(err).Str("message_id", m.ID).Msg("Could not bridge ChatGPT link preview image")
			} else {
				preview.ImageType, preview.ImageSize = image.MIME, event.IntOrString(len(image.Data))
				preview.ImageWidth, preview.ImageHeight = event.IntOrString(image.Width), event.IntOrString(image.Height)
			}
		}
		previews = append(previews, preview)
	}
	return previews
}

func messageAttachments(m chatgpt.Message) []incomingAttachment {
	result := make([]incomingAttachment, len(m.Content.Attachments))
	occurrences := make(map[string]int)
	for i, raw := range m.Content.Attachments {
		var attachment incomingAttachment
		if json.Unmarshal(raw, &attachment) != nil {
			attachment = incomingAttachment{Type: "unsupported"}
		}
		key := "file:" + attachment.FileID
		if attachment.AttachmentID != "" {
			key = "attachment:" + attachment.AttachmentID
		} else if attachment.Type != "file" {
			key = "unsupported:" + attachment.Type
		}
		occurrences[key]++
		hash := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d", key, occurrences[key])))
		attachment.PartID = networkid.PartID("attachment-" + hex.EncodeToString(hash[:]))
		result[i] = attachment
	}
	return result
}

const browserActivityNotice = "This browser card needs the ChatGPT interface: https://chatgpt.com/dots/home"

func hasBrowserActivity(m chatgpt.Message) bool {
	raw, ok := m.Metadata["browser_activity"]
	if !ok {
		return false
	}
	switch strings.TrimSpace(string(raw)) {
	case "", "null", "false", `""`, "0", "[]":
		return false
	default:
		return true
	}
}

func hasMessageBody(m chatgpt.Message) bool {
	return m.Content.Text != "" || m.Content.Elicitation != nil || hasBrowserActivity(m)
}

func renderIncomingText(m chatgpt.Message, text string) *event.MessageEventContent {
	if text == "" && m.Content.Elicitation == nil && hasBrowserActivity(m) {
		return &event.MessageEventContent{MsgType: event.MsgNotice, Body: browserActivityNotice}
	}
	return renderText(text)
}

func (c *Client) warnUnrecognized(m chatgpt.Message, existing []*database.Message) {
	var unrecognized []string
	for _, key := range m.Content.Unknown {
		unrecognized = append(unrecognized, "content."+key)
	}
	unknownMetadata := map[string]json.RawMessage{}
	for key, value := range m.Metadata {
		switch key {
		case "turn_trigger", "elicitation_delivery", "elicitation_delivery_route", "elicitation_routing_method", "approval_ref", "option_picker", "browser_activity", "browser_activity_moved_from":
		case "plugin_approval_caption":
			switch strings.TrimSpace(string(value)) {
			case "", "null", "false", `""`:
			default:
				unknownMetadata[key] = value
			}
		default:
			unknownMetadata[key] = value
		}
	}
	for _, key := range shape.Keys(unknownMetadata) {
		unrecognized = append(unrecognized, "message_metadata."+key)
	}
	for _, raw := range m.Content.Attachments {
		var fields map[string]json.RawMessage
		_ = json.Unmarshal(raw, &fields)
		var kind string
		_ = json.Unmarshal(fields["type"], &kind)
		switch kind {
		case "file", "thread", "link", "widget":
			continue
		}
		unrecognized = append(unrecognized, "attachment."+kind+"("+strings.Join(shape.Keys(fields), ",")+")")
	}
	if m.Deleted == nil && !hasMessageBody(m) && len(mappedAttachments(m, existing)) == 0 {
		unrecognized = append(unrecognized, "no_content")
	}
	c.mu.Lock()
	var fresh []string
	for _, key := range unrecognized {
		if !c.unrecognized[key] {
			if c.unrecognized == nil {
				c.unrecognized = make(map[string]bool)
			}
			c.unrecognized[key] = true
			fresh = append(fresh, key)
		}
	}
	c.mu.Unlock()
	if len(fresh) > 0 {
		c.login.Log.Warn().Str("message_id", m.ID).Strs("unrecognized", fresh).Msg("ChatGPT message has content the bridge doesn't recognize")
	}
}

func outgoingMediaAnchor(existing []*database.Message) bool {
	for _, part := range existing {
		if md, ok := part.Metadata.(*MessageMetadata); ok && part.PartID == "" && md.OutgoingMedia {
			return true
		}
	}
	return false
}

func mappedAttachments(m chatgpt.Message, existing []*database.Message) []incomingAttachment {
	var attachments []incomingAttachment
	seen := make(map[networkid.PartID]bool)
	for _, attachment := range messageAttachments(m) {
		if attachment.Type != "link" {
			attachments = append(attachments, attachment)
			seen[attachment.PartID] = true
		}
	}
	for _, part := range existing {
		md, ok := part.Metadata.(*MessageMetadata)
		if !ok || !md.OutgoingMedia || part.PartID != "" {
			continue
		}
		for i, attachment := range attachments {
			if md.Attachment == nil || attachment.Type == md.Attachment.Type && (attachment.AttachmentID != "" && attachment.AttachmentID == md.Attachment.AttachmentID || attachment.AttachmentID == "" && attachment.FileID == md.Attachment.FileID) {
				attachments[i].PartID = ""
				seen[""] = true
				break
			}
		}
	}
	if m.Deleted == nil {
		for _, part := range existing {
			md, ok := part.Metadata.(*MessageMetadata)
			if !ok || seen[part.PartID] {
				continue
			}
			var attachment incomingAttachment
			if md.Attachment != nil {
				attachment = *md.Attachment
			} else if md.Thread != nil {
				attachment = incomingAttachment{Type: "thread", ThreadID: md.Thread.ID}
			} else {
				continue
			}
			attachment.PartID = part.PartID
			attachments = append(attachments, attachment)
			seen[part.PartID] = true
		}
	}
	return attachments
}

func captionPart(m chatgpt.Message, attachments []incomingAttachment, existing []*database.Message) networkid.PartID {
	for _, part := range existing {
		if md, ok := part.Metadata.(*MessageMetadata); ok && md.TextAnchor && hasMessageBody(m) {
			return part.PartID
		}
	}
	for _, part := range existing {
		if md, ok := part.Metadata.(*MessageMetadata); ok && md.Caption {
			for _, attachment := range attachments {
				if attachment.PartID == part.PartID {
					return part.PartID
				}
			}
		}
	}
	if len(attachments) > 0 {
		return attachments[0].PartID
	}
	return ""
}

func textPartID(m chatgpt.Message, existing []*database.Message) networkid.PartID {
	for _, part := range existing {
		if md, ok := part.Metadata.(*MessageMetadata); ok && md.TextAnchor || part.PartID == "" && (!ok || !md.OutgoingMedia) {
			return part.PartID
		}
	}
	for _, attachment := range messageAttachments(m) {
		if attachment.Type == "link" {
			for _, part := range existing {
				if part.PartID == attachment.PartID {
					return part.PartID
				}
			}
		}
	}
	if outgoingMediaAnchor(existing) {
		return "caption"
	}
	return ""
}

func expectedIncomingParts(m chatgpt.Message, existing []*database.Message) map[networkid.PartID]bool {
	parts := make(map[networkid.PartID]bool)
	attachments := mappedAttachments(m, existing)
	for _, part := range existing {
		if isPollVoteOrEnd(part) {
			parts[part.PartID] = true
		}
	}
	if m.Deleted != nil {
		return parts
	}
	if len(attachments) == 0 {
		if hasMessageBody(m) {
			parts[textPartID(m, existing)] = true
		}
	} else {
		for _, attachment := range attachments {
			parts[attachment.PartID] = true
		}
		parts[captionPart(m, attachments, existing)] = true
	}
	links := make(map[networkid.PartID]bool)
	for _, attachment := range messageAttachments(m) {
		if attachment.Type == "link" {
			links[attachment.PartID] = true
		}
	}
	for _, part := range existing {
		if md, ok := part.Metadata.(*MessageMetadata); ok && (md.OutgoingMedia || !md.TextAnchor && strings.HasPrefix(string(part.PartID), "attachment-") && !links[part.PartID]) {
			parts[part.PartID] = true
		}
	}
	return parts
}

func incomingStale(m chatgpt.Message, existing []*database.Message) bool {
	for _, part := range existing {
		if part.PartID == "deleted" && m.Deleted == nil {
			return true
		}
		if md, ok := part.Metadata.(*MessageMetadata); ok && !m.Updated.IsZero() && md.Updated.After(m.Updated) {
			return true
		}
	}
	return false
}

func incomingSaved(m chatgpt.Message, existing []*database.Message) bool {
	expected := incomingRevisions(m, existing)
	for _, part := range existing {
		revision, wanted := expected[part.PartID]
		if !wanted {
			continue
		}
		md, ok := part.Metadata.(*MessageMetadata)
		if !ok || md.Revision != revision {
			return false
		}
		delete(expected, part.PartID)
	}
	return len(expected) == 0
}

func (c *Client) convertIncoming(ctx context.Context, state *RoomState, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, m chatgpt.Message, existing []*database.Message) (*bridgev2.ConvertedMessage, error) {
	c.mu.RLock()
	api := c.api
	c.mu.RUnlock()
	return c.convertIncomingMessage(ctx, api, state, portal, intent, m, existing, true)
}

func (c *Client) convertIncomingMessage(ctx context.Context, api *chatgpt.Client, state *RoomState, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, m chatgpt.Message, existing []*database.Message, resolveReply bool) (*bridgev2.ConvertedMessage, error) {
	revisions := incomingRevisions(m, existing)
	current := make(map[networkid.PartID]bool)
	for _, old := range existing {
		if md, ok := old.Metadata.(*MessageMetadata); ok && md.Revision == revisions[old.PartID] {
			current[old.PartID] = true
		}
	}
	result := &bridgev2.ConvertedMessage{}
	nativeReply(m, result, existing)
	if resolveReply && existing == nil && result.ReplyTo != nil {
		var err error
		if result.ThreadRoot, err = c.replyTargetThread(ctx, state, result.ReplyTo.MessageID); err != nil {
			return nil, err
		}
	}
	if resolveReply && existing == nil && m.Sender == state.DotMember && result.ReplyTo != nil {
		result.ReplyTo.MessageID = c.answeredPickerReplyTarget(ctx, state, result.ReplyTo.MessageID)
	}
	polls := make(map[networkid.PartID]*database.Message)
	for _, old := range existing {
		if md, ok := old.Metadata.(*MessageMetadata); ok && len(md.PollOptions) > 0 {
			polls[old.PartID] = old
		}
	}
	var answers []pollAnswer
	var picker string
	if existing == nil && m.Deleted == nil && m.Sender == state.DotMember && len(confirmationQuestion(m)) <= maxPollQuestionBytes {
		answers = confirmationPollAnswers(m.Content.Elicitation)
		if len(answers) == 0 && strings.TrimSpace(m.Content.Text) != "" {
			answers, picker = optionPickerPoll(m)
		}
	}
	if len(answers) > maxPollAnswers {
		answers, picker = nil, ""
	}
	attachments := mappedAttachments(m, existing)
	caption := captionPart(m, attachments, existing)
	if m.Deleted != nil || (!hasMessageBody(m) && len(attachments) == 0) {
		return result, nil
	}
	add := func(id networkid.PartID, content *event.MessageEventContent, thread *chatgpt.ThreadStatus, attachment *incomingAttachment, media *event.MessageEventContent) {
		confirmation := ""
		elicitationStatus := ""
		if m.Sender == state.DotMember && m.Content.Elicitation != nil {
			confirmation = m.Content.Elicitation.Definition()
			if m.Content.Elicitation.Status != "" && m.Content.Elicitation.Status != "pending" && len(answers) == 0 {
				elicitationStatus = m.Content.Elicitation.Status
			}
		}
		part := &bridgev2.ConvertedMessagePart{ID: id, Type: event.EventMessage, Content: content, DBMetadata: &MessageMetadata{Attachment: attachment, Media: media, Caption: attachment != nil && id == caption, Updated: m.Updated, Confirmation: confirmation, ElicitationStatus: elicitationStatus, Revision: revisions[id], Thread: thread, TextAnchor: attachment == nil, OutgoingMedia: id == "" && outgoingMediaAnchor(existing)}}
		if poll := polls[id]; poll != nil {
			md := poll.Metadata.(*MessageMetadata)
			part.Type, part.DontBridge = event.EventUnstablePollStart, true
			part.DBMetadata.(*MessageMetadata).PollOptions = md.PollOptions
			part.DBMetadata.(*MessageMetadata).Confirmation = md.Confirmation
			part.DBMetadata.(*MessageMetadata).OptionPicker = md.OptionPicker
		} else if attachment == nil && len(answers) > 0 {
			options := make([]string, len(answers))
			for i, answer := range answers {
				options[i] = answer.ID
			}
			part.Type, part.Extra = event.EventUnstablePollStart, confirmationPoll(confirmationQuestion(m), answers)
			part.DBMetadata.(*MessageMetadata).PollOptions = options
			part.DBMetadata.(*MessageMetadata).OptionPicker = picker
		}
		result.Parts = append(result.Parts, part)
	}
	text := confirmationText(m, c.connector.bridge.Config.CommandPrefix)
	if len(attachments) == 0 {
		partID := textPartID(m, existing)
		if !current[partID] {
			content := renderIncomingText(m, text)
			if polls[partID] == nil && len(answers) == 0 {
				content.BeeperLinkPreviews = c.linkPreviews(ctx, api, portal, intent, m)
			}
			add(partID, content, nil, nil, nil)
		}
		return result, nil
	}
	if !current[caption] {
		for _, old := range existing {
			if md, ok := old.Metadata.(*MessageMetadata); ok && md.TextAnchor && old.PartID == caption {
				content := renderIncomingText(m, text)
				if polls[caption] == nil {
					content.BeeperLinkPreviews = c.linkPreviews(ctx, api, portal, intent, m)
				}
				add(caption, content, nil, nil, nil)
				break
			}
		}
	}
	if api == nil || ctx.Err() != nil {
		return nil, &chatgpt.AttachmentStorageError{Reason: "ChatGPT connection unavailable for attachment download"}
	}
	for _, attachment := range attachments {
		if current[attachment.PartID] {
			continue
		}
		content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: "[Unsupported ChatGPT attachment]"}
		var thread *chatgpt.ThreadStatus
		var media *event.MessageEventContent
		if attachment.Type == "file" {
			var err error
			for _, old := range existing {
				if md, ok := old.Metadata.(*MessageMetadata); ok && old.PartID == attachment.PartID && md.Attachment != nil && md.Attachment.FileID == attachment.FileID && md.Media != nil {
					cached := *md.Media
					content = &cached
					media = md.Media
					break
				}
			}
			exhausted := false
			if media == nil {
				if !resolveReply && c.backfillMediaExhausted(state.Profile.Room, m.ID+"\x00"+attachment.FileID) {
					content = &event.MessageEventContent{MsgType: event.MsgNotice, Body: "[ChatGPT attachment unavailable: ChatGPT attachment download is not ready]"}
					exhausted = true
				} else {
					content, err = c.incomingFile(ctx, api, state, portal, intent, attachment.FileID)
				}
			}
			if err != nil {
				var unavailable *chatgpt.AttachmentUnavailableError
				var storage *chatgpt.AttachmentStorageError
				if ctx.Err() != nil {
					return nil, err
				}
				if errors.As(err, &unavailable) {
					logEvt := c.login.Log.Warn()
					if !resolveReply && (unavailable.Status == http.StatusNotFound || unavailable.Status == http.StatusGone) {
						logEvt = c.login.Log.Debug()
					}
					logEvt = logEvt.
						Str("message_id", m.ID).
						Str("file_id", attachment.FileID).
						Str("reason", unavailable.Reason).
						Bool("backfill", !resolveReply)
					if unavailable.Host != "" {
						logEvt = logEvt.Str("download_host", unavailable.Host)
					}
					if unavailable.PathPrefix != "" {
						logEvt = logEvt.Str("download_path_prefix", unavailable.PathPrefix)
					}
					if unavailable.Status != 0 {
						logEvt = logEvt.Int("status", unavailable.Status)
					}
					if unavailable.Size > 0 {
						logEvt = logEvt.Int64("size", unavailable.Size)
					}
					if unavailable.Limit > 0 {
						logEvt = logEvt.Int64("limit", unavailable.Limit)
					}
					logEvt.Msg("Bridging ChatGPT attachment as unavailable notice")
					content = &event.MessageEventContent{MsgType: event.MsgNotice, Body: "[ChatGPT attachment unavailable: " + unavailable.Reason + "]"}
				} else if !resolveReply {
					if errors.As(err, &storage) {
						if storage.NotReady {
							mediaKey := m.ID + "\x00" + attachment.FileID
							if time.Since(m.Created) > 10*time.Minute || c.recordBackfillMediaFailure(state.Profile.Room, mediaKey) >= maxMessageAttempts {
								content = &event.MessageEventContent{MsgType: event.MsgNotice, Body: "[ChatGPT attachment unavailable: " + storage.Reason + "]"}
							} else {
								return nil, err
							}
						} else if storage.Status >= 400 && storage.Status < 500 && storage.Status != http.StatusRequestTimeout && storage.Status != http.StatusTooEarly && storage.Status != http.StatusTooManyRequests {
							content = &event.MessageEventContent{MsgType: event.MsgNotice, Body: "[ChatGPT attachment unavailable: " + storage.Reason + "]"}
						} else {
							return nil, fmt.Errorf("%w: %w", bridgev2.ErrIgnoringRemoteEvent, err)
						}
					} else if !shouldAbortBackfillOnError(ctx, err) {
						content = &event.MessageEventContent{MsgType: event.MsgNotice, Body: "[ChatGPT attachment unavailable: " + err.Error() + "]"}
					} else {
						return nil, err
					}
				} else if errors.As(err, &storage) {
					return nil, fmt.Errorf("%w: %w", bridgev2.ErrIgnoringRemoteEvent, err)
				} else {
					return nil, err
				}
			} else if !resolveReply && !exhausted {
				c.clearBackfillMediaFailure(state.Profile.Room, m.ID+"\x00"+attachment.FileID)
			}
			if err == nil && !exhausted && media == nil {
				cached := *content
				media = &cached
			}
		} else if attachment.Type == "thread" {
			thread = m.Threads[attachment.ThreadID]
			content = &event.MessageEventContent{MsgType: event.MsgNotice, Body: threadBody(thread)}
		} else if attachment.Type == "widget" {
			content = &event.MessageEventContent{MsgType: event.MsgNotice, Body: "This card needs the ChatGPT interface: https://chatgpt.com/dots/home"}
		}
		if attachment.PartID == caption && text != "" {
			applyCaption(content, text)
			content.BeeperLinkPreviews = c.linkPreviews(ctx, api, portal, intent, m)
		}
		add(attachment.PartID, content, thread, &attachment, media)
	}
	return result, nil
}

const (
	incomingFileTimeout = 5 * time.Minute
	mimeSniffBytes      = 4096
)

func (c *Client) incomingFile(ctx context.Context, api *chatgpt.Client, state *RoomState, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, fileID string) (*event.MessageEventContent, error) {
	if fileID == "" {
		return nil, &chatgpt.AttachmentUnavailableError{Reason: "missing file identity"}
	}
	dlCtx, cancel := context.WithTimeout(ctx, incomingFileTimeout)
	defer cancel()
	maxSize := c.connector.maxDownloadSize()
	stream, err := api.OpenAttachment(dlCtx, state.Profile.Room, fileID, maxSize)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if dlCtx.Err() != nil && errors.Is(err, context.DeadlineExceeded) {
			if c.login != nil {
				c.login.Log.Warn().Err(err).Str("file_id", fileID).Msg("ChatGPT attachment download timed out")
			}
			return nil, &chatgpt.AttachmentStorageError{Reason: "attachment download timed out", Err: err}
		}
		return nil, err
	}
	defer stream.Close()
	name := path.Base(strings.ReplaceAll(stream.Name, "\\", "/"))
	if name == "" || name == "." || name == "/" {
		name = "attachment"
	}
	headBuf := make([]byte, mimeSniffBytes)
	headLen, headErr := io.ReadFull(stream, headBuf)
	head := headBuf[:headLen]
	shortRead := headErr == io.EOF || headErr == io.ErrUnexpectedEOF
	if headErr != nil && !shortRead {
		return nil, c.classifyDownloadReadError(ctx, dlCtx, fileID, stream.Host, headErr)
	}
	mimeType := chatgpt.DetectAttachmentMIME(stream.MIME, name, head)
	var mxcURL id.ContentURIString
	var encFile *event.EncryptedFileInfo
	var written int64
	var width, height int
	if shortRead {
		written = int64(len(head))
		if strings.HasPrefix(mimeType, "image/") {
			if cfg, _, decErr := image.DecodeConfig(bytes.NewReader(head)); decErr == nil && cfg.Width > 0 && cfg.Height > 0 {
				width, height = cfg.Width, cfg.Height
			}
		}
		mxcURL, encFile, err = intent.UploadMedia(dlCtx, portal.MXID, head, name, mimeType)
	} else {
		uploadSize := stream.ContentLength
		if uploadSize < 0 {
			uploadSize = 0
		}
		mxcURL, encFile, err = intent.UploadMediaStream(dlCtx, portal.MXID, uploadSize, false, func(writer io.Writer) (*bridgev2.FileStreamResult, error) {
			if _, writeErr := writer.Write(head); writeErr != nil {
				return nil, writeErr
			}
			copied, copyErr := io.Copy(writer, stream)
			written = int64(len(head)) + copied
			if copyErr != nil {
				var unavailable *chatgpt.AttachmentUnavailableError
				var storage *chatgpt.AttachmentStorageError
				if errors.As(copyErr, &unavailable) || errors.As(copyErr, &storage) {
					return nil, c.classifyDownloadReadError(ctx, dlCtx, fileID, stream.Host, copyErr)
				}
				return nil, copyErr
			}
			if strings.HasPrefix(mimeType, "image/") {
				var imgReader io.Reader
				if b, ok := writer.(*bytes.Buffer); ok {
					imgReader = bytes.NewReader(b.Bytes())
				} else if rs, ok := writer.(io.ReadSeeker); ok {
					if _, seekErr := rs.Seek(0, io.SeekStart); seekErr == nil {
						imgReader = rs
					}
				}
				if imgReader != nil {
					if cfg, _, decErr := image.DecodeConfig(imgReader); decErr == nil && cfg.Width > 0 && cfg.Height > 0 {
						width, height = cfg.Width, cfg.Height
					}
				}
			}
			return &bridgev2.FileStreamResult{FileName: name, MimeType: mimeType}, nil
		})
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		var unavailable *chatgpt.AttachmentUnavailableError
		var storage *chatgpt.AttachmentStorageError
		var httpErr mautrix.HTTPError
		if errors.As(err, &unavailable) {
			return nil, unavailable
		} else if errors.As(err, &storage) {
			return nil, storage
		} else if errors.Is(err, bridgev2.ErrMediaTooLarge) || errors.Is(err, mautrix.MTooLarge) || (errors.As(err, &httpErr) && httpErr.IsStatus(http.StatusRequestEntityTooLarge)) {
			size := stream.ContentLength
			if size <= 0 {
				size = written
			}
			return nil, &chatgpt.AttachmentUnavailableError{
				Reason:     "file exceeds the Matrix media limit",
				Host:       stream.Host,
				PathPrefix: stream.PathPrefix,
				Size:       size,
				Limit:      c.connector.maxDownloadSize(),
			}
		} else if dlCtx.Err() != nil && errors.Is(err, context.DeadlineExceeded) {
			if c.login != nil {
				c.login.Log.Warn().Err(err).Str("file_id", fileID).Msg("Matrix attachment upload timed out")
			}
			return nil, &chatgpt.AttachmentStorageError{Reason: "Matrix attachment upload timed out", Err: err}
		} else {
			status := 0
			if errors.As(err, &httpErr) {
				if httpErr.Response != nil {
					status = httpErr.Response.StatusCode
				} else if httpErr.RespError != nil {
					status = httpErr.RespError.StatusCode
				}
			}
			if c.login != nil {
				c.login.Log.Warn().Err(err).Str("file_id", fileID).Int("status", status).Msg("Matrix attachment upload failed")
			}
			return nil, &chatgpt.AttachmentStorageError{Status: status, Reason: "Matrix attachment upload failed", Err: err}
		}
	}
	content := &event.MessageEventContent{
		MsgType:  event.MsgFile,
		Body:     name,
		FileName: name,
		URL:      mxcURL,
		File:     encFile,
		Info:     &event.FileInfo{MimeType: mimeType, Size: int(written), Width: max(0, width), Height: max(0, height)},
	}
	if strings.HasPrefix(mimeType, "image/") {
		content.MsgType = event.MsgImage
	} else if strings.HasPrefix(mimeType, "video/") {
		content.MsgType = event.MsgVideo
	} else if strings.HasPrefix(mimeType, "audio/") {
		content.MsgType = event.MsgAudio
	}
	return content, nil
}

func (c *Client) classifyDownloadReadError(ctx, dlCtx context.Context, fileID, host string, err error) error {
	var unavailable *chatgpt.AttachmentUnavailableError
	if errors.As(err, &unavailable) {
		return unavailable
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	cause := err
	var storage *chatgpt.AttachmentStorageError
	if errors.As(err, &storage) && storage.Err != nil {
		cause = storage.Err
	}
	if dlCtx.Err() != nil && errors.Is(cause, context.DeadlineExceeded) {
		if c.login != nil {
			c.login.Log.Warn().Err(cause).Str("file_id", fileID).Str("download_host", host).Msg("ChatGPT attachment download timed out")
		}
		return &chatgpt.AttachmentStorageError{Reason: "attachment download timed out", Err: cause}
	}
	if c.login != nil {
		c.login.Log.Warn().Err(cause).Str("file_id", fileID).Str("download_host", host).Msg("ChatGPT attachment download interrupted")
	}
	if storage != nil {
		return storage
	}
	return &chatgpt.AttachmentStorageError{Reason: "attachment download interrupted", Err: err}
}

type mediaRetryError struct{ error }

func (e mediaRetryError) Error() string {
	return "ChatGPT attachment download failed; checkpoint retained for retry: " + e.error.Error()
}

func (e mediaRetryError) Unwrap() error { return e.error }

type messageError struct{ error }

func (e messageError) Unwrap() error { return e.error }

func onlyMediaRetries(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, member := range joined.Unwrap() {
			if member != nil && !onlyMediaRetries(member) {
				return false
			}
		}
		return true
	}
	_, ok := err.(mediaRetryError)
	return ok
}
