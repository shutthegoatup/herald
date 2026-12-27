package sms

import (
	"errors"
	"fmt"
	"regexp"
	"time"
	"unicode/utf8"
)

// Message is one text to one number.
type Message struct {
	// ID identifies the message to its provider's callbacks, the same each time it is
	// sent. It must be 1 to 64 letters, digits, '-' or '_', such as a UUID.
	ID string
	// To is the recipient's number in E.164 form, such as +447700900123.
	To string
	// Body is the text, at most MaxBody characters.
	Body string
	// NotAfter, if set, is when the text stops being worth delivering, as for a code that
	// expires: a provider that queues it past then drops it rather than delivering it late.
	NotAfter time.Time
}

// MaxBody is the most characters a body may have: the most a provider sends as one message,
// in up to ten segments.
const MaxBody = 1600

// ErrMessage is a message that can't be sent as it is: trying again won't help.
var ErrMessage = errors.New("sms: the message can't be sent")

var (
	e164 = regexp.MustCompile(`^\+[1-9][0-9]{6,14}$`)
	id   = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
)

// ValidNumber says whether the number is in E.164 form, such as +447700900123.
func ValidNumber(number string) bool { return e164.MatchString(number) }

// Validate reports why the message can't be sent, as an error wrapping ErrMessage, or nil.
func (m Message) Validate() error {
	switch {
	case !id.MatchString(m.ID):
		return fmt.Errorf("%w: the ID must be 1 to 64 letters, digits, '-' or '_'", ErrMessage)
	case !e164.MatchString(m.To):
		return fmt.Errorf("%w: To must be an E.164 number, such as +447700900123", ErrMessage)
	case m.Body == "":
		return fmt.Errorf("%w: the body is empty", ErrMessage)
	case !utf8.ValidString(m.Body):
		return fmt.Errorf("%w: the body isn't UTF-8", ErrMessage)
	case utf8.RuneCountInString(m.Body) > MaxBody:
		return fmt.Errorf("%w: the body is longer than %d characters", ErrMessage, MaxBody)
	}
	return nil
}
