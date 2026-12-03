package outbox

import (
	"fmt"
	"strings"
)

// messageIdSeparator joins the parts of a MessageId.
const messageIdSeparator = ":"

// JoinMessageId joins parts with ':'. Every part must be non-empty and free of
// ':'; otherwise it fails with ErrInvalidMessageId.
func JoinMessageId(parts ...string) (MessageId, error) {
	if len(parts) == 0 {
		return "", fmt.Errorf("%w: at least one part is required", ErrInvalidMessageId)
	}
	for _, part := range parts {
		if err := validateMessageIdPart(part); err != nil {
			return "", err
		}
	}
	return MessageId(strings.Join(parts, messageIdSeparator)), nil
}

// DeriveMessageId appends parts to base, which must itself be a valid joined
// value (non-empty segments between ':'). It builds the identity of a message
// caused by another one, for example a report caused by a received document.
// At least one part is required, so the result differs from base.
func DeriveMessageId(base MessageId, parts ...string) (MessageId, error) {
	if err := base.Validate(); err != nil {
		return "", err
	}
	if len(parts) == 0 {
		return "", fmt.Errorf("%w: at least one part is required", ErrInvalidMessageId)
	}
	joined, err := JoinMessageId(parts...)
	if err != nil {
		return "", err
	}
	return base + MessageId(messageIdSeparator) + joined, nil
}

// Validate reports whether the value is a joined MessageId: non-empty
// segments between ':'.
func (messageId MessageId) Validate() error {
	if messageId == "" {
		return fmt.Errorf("%w: the value is empty", ErrInvalidMessageId)
	}
	for part := range strings.SplitSeq(string(messageId), messageIdSeparator) {
		if part == "" {
			return fmt.Errorf("%w: %q has an empty segment", ErrInvalidMessageId, string(messageId))
		}
	}
	return nil
}

func validateMessageIdPart(part string) error {
	switch {
	case part == "":
		return fmt.Errorf("%w: a part is empty", ErrInvalidMessageId)
	case strings.Contains(part, messageIdSeparator):
		return fmt.Errorf("%w: part %q contains %q", ErrInvalidMessageId, part, messageIdSeparator)
	}
	return nil
}
