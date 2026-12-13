package connector

import (
	"context"
	"errors"

	"github.com/beeper/chatgpt-dots/pkg/chatgpt"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

func (c *Client) findReplyRequest(ctx context.Context, api *chatgpt.Client, state *RoomState, requestID, replyTo string) (*chatgpt.Message, error) {
	target, err := api.Message(ctx, state.Profile.Room, replyTo)
	if err != nil {
		return nil, err
	}
	root := target.ReplyRootMessageID
	if root == "" {
		root = target.ID
	}
	before := ""
	seen := make(map[string]bool)
	for !seen[before] {
		seen[before] = true
		page, err := api.Replies(ctx, state.Profile.Room, root, before)
		if err != nil {
			return nil, err
		}
		for _, message := range page.Items {
			if message.RequestID == requestID && message.Sender == state.HumanMember {
				return &message, nil
			}
		}
		if page.Prev == "" {
			return nil, nil
		}
		before = page.Prev
	}
	return nil, errors.New("reply pagination repeated; refusing another POST")
}

func (c *Client) matrixReplyTarget(msg *bridgev2.MatrixMessage) (string, error) {
	for _, target := range []*database.Message{msg.ReplyTo, msg.ThreadRoot} {
		if target != nil && (target.ID == "" || target.Room != msg.Portal.PortalKey || target.Room.Receiver != c.login.ID) {
			return "", errors.New("reply target belongs to another Dot chat")
		}
	}
	if msg.ReplyTo != nil && isTaskItem(msg.ReplyTo.ID) {
		return string(msg.ReplyTo.ThreadRoot), nil
	} else if msg.ReplyTo != nil {
		return string(msg.ReplyTo.ID), nil
	} else if msg.ThreadRoot != nil {
		return string(msg.ThreadRoot.ID), nil
	} else if msg.Content.RelatesTo != nil && (msg.Content.RelatesTo.GetReplyTo() != "" || msg.Content.RelatesTo.GetThreadParent() != "") {
		return "", errors.New("reply target has not been bridged to ChatGPT")
	}
	return "", nil
}

func (c *Client) answeredPickerReplyTarget(ctx context.Context, state *RoomState, target networkid.MessageID) networkid.MessageID {
	c.mu.RLock()
	api := c.api
	c.mu.RUnlock()
	if api == nil {
		return target
	} else if part, err := c.connector.bridge.DB.Message.GetFirstPartByID(ctx, c.login.ID, target); err != nil || part != nil {
		return target
	}
	answer, err := api.Message(ctx, state.Profile.Room, string(target))
	if err != nil {
		c.login.Log.Debug().Err(err).Str("message_id", string(target)).Msg("Could not look up unbridged reply target")
		return target
	}
	if _, ok := answer.OptionPickerSelection(); !ok || answer.Sender != state.HumanMember {
		return target
	}
	return networkid.MessageID(answer.ReplyTo.MessageID)
}

func (c *Client) replyTargetThread(ctx context.Context, state *RoomState, target networkid.MessageID) (*networkid.MessageID, error) {
	parts, err := c.connector.bridge.DB.Message.GetAllPartsByID(ctx, c.login.ID, target)
	if err != nil || len(parts) == 0 {
		return nil, err
	}
	for _, part := range parts {
		if part.ThreadRoot != "" {
			return &part.ThreadRoot, nil
		} else if md, ok := part.Metadata.(*MessageMetadata); ok && md.Attachment != nil && md.Attachment.Type == "thread" {
			return nil, nil
		}
	}
	if last, err := c.connector.bridge.DB.Message.GetLastThreadMessage(ctx, c.key(state), target); err != nil || last == nil || last.ThreadRoot == "" {
		return nil, err
	}
	return &target, nil
}

// ChatGPT shows Dot replies inline in the main chat, so they bridge as plain
// replies. Messages bridged into a Matrix thread before that keep their thread
// so later parts stay with the rest of the message.
func nativeReply(m chatgpt.Message, result *bridgev2.ConvertedMessage, existing []*database.Message) {
	target := m.ReplyRootMessageID
	if m.ReplyTo != nil && m.ReplyTo.MessageID != "" {
		target = m.ReplyTo.MessageID
	}
	if target != "" && target != m.ID {
		result.ReplyTo = &networkid.MessageOptionalPartID{MessageID: networkid.MessageID(target)}
	}
	for _, part := range existing {
		if part.ThreadRoot != "" {
			root := part.ThreadRoot
			result.ThreadRoot = &root
			return
		}
	}
}
