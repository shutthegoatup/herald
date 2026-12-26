package email

import (
	"errors"
	"fmt"
	"net/mail"
	"net/url"
	"strings"

	gomail "github.com/wneessen/go-mail"
)

// Message is one email to one recipient. A message sent to several people is sent to each
// on their own, so a refusal of one doesn't drop the others, and a bounce or complaint says
// whose it is.
type Message struct {
	// ID identifies the message, and becomes its Message-ID, <ID@domain of From>, the same
	// each time it is sent. It must be a dot-atom, such as a UUID.
	ID string
	// From is the sender's address, with a display name if wanted.
	From string
	// To is the one recipient's address, with a display name if wanted.
	To      string
	ReplyTo string
	Subject string
	// Text and HTML are the body; either or both.
	Text, HTML string
	// Header holds extra headers, such as a relay's tags. Names must be RFC 5322 field names
	// and values may hold no line break.
	Header map[string]string
	// Unsubscribe, if set, is an https URL that unsubscribes the recipient with one click,
	// sent as RFC 8058's List-Unsubscribe and List-Unsubscribe-Post.
	Unsubscribe string
}

// ErrMessage is a message that can't be sent as it is: trying again won't help.
var ErrMessage = errors.New("email: the message can't be sent")

// build makes the message go-mail sends.
func (m Message) build() (*gomail.Msg, error) {
	if !dotAtom(m.ID) {
		return nil, fmt.Errorf("%w: the ID must be a dot-atom", ErrMessage)
	}
	from, err := mail.ParseAddress(m.From)
	if err != nil {
		return nil, fmt.Errorf("%w: From: %w", ErrMessage, err)
	}
	if _, err := mail.ParseAddress(m.To); err != nil {
		return nil, fmt.Errorf("%w: To: %w", ErrMessage, err)
	}
	if m.Text == "" && m.HTML == "" {
		return nil, fmt.Errorf("%w: it has no body", ErrMessage)
	}
	if strings.ContainsAny(m.Subject, "\r\n") {
		return nil, fmt.Errorf("%w: the subject holds a line break", ErrMessage)
	}
	msg := gomail.NewMsg()
	if err := msg.From(m.From); err != nil {
		return nil, fmt.Errorf("%w: From: %w", ErrMessage, err)
	}
	if err := msg.To(m.To); err != nil {
		return nil, fmt.Errorf("%w: To: %w", ErrMessage, err)
	}
	if m.ReplyTo != "" {
		if err := msg.ReplyTo(m.ReplyTo); err != nil {
			return nil, fmt.Errorf("%w: Reply-To: %w", ErrMessage, err)
		}
	}
	domain := from.Address[strings.LastIndexByte(from.Address, '@')+1:]
	msg.SetMessageIDWithValue(m.ID + "@" + domain)
	msg.SetDate()
	msg.Subject(m.Subject)
	switch {
	case m.Text != "" && m.HTML != "":
		msg.SetBodyString(gomail.TypeTextPlain, m.Text)
		msg.AddAlternativeString(gomail.TypeTextHTML, m.HTML)
	case m.Text != "":
		msg.SetBodyString(gomail.TypeTextPlain, m.Text)
	default:
		msg.SetBodyString(gomail.TypeTextHTML, m.HTML)
	}
	for name, value := range m.Header {
		if !fieldName(name) || reserved(name) || strings.ContainsAny(value, "\r\n") {
			return nil, fmt.Errorf("%w: header %q", ErrMessage, name)
		}
		msg.SetGenHeader(gomail.Header(name), value)
	}
	if m.Unsubscribe != "" {
		if u, err := url.Parse(m.Unsubscribe); err != nil || u.Scheme != "https" || u.Host == "" {
			return nil, fmt.Errorf("%w: Unsubscribe must be an https URL", ErrMessage)
		}
		if err := msg.SetListUnsubscribeOneClick(m.Unsubscribe); err != nil {
			return nil, fmt.Errorf("%w: Unsubscribe: %w", ErrMessage, err)
		}
	}
	return msg, nil
}

// dotAtom is RFC 5322 §3.2.3's dot-atom-text, as a Message-ID's left part.
func dotAtom(s string) bool {
	if s == "" || len(s) > 200 || s[0] == '.' || s[len(s)-1] == '.' || strings.Contains(s, "..") {
		return false
	}
	for _, r := range s {
		if !atext(r) && r != '.' {
			return false
		}
	}
	return true
}

func atext(r rune) bool {
	return 'a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9' ||
		strings.ContainsRune("!#$%&'*+-/=?^_`{|}~", r)
}

// reserved is a header Message sets itself, or one that would add a recipient.
func reserved(name string) bool {
	switch n := strings.ToLower(name); n {
	case "from", "sender", "to", "cc", "bcc", "reply-to", "subject", "date", "message-id",
		"mime-version", "list-unsubscribe", "list-unsubscribe-post":
		return true
	default:
		return strings.HasPrefix(n, "content-") || strings.HasPrefix(n, "resent-")
	}
}

// fieldName is RFC 5322 §3.6.8's field name: printable ASCII but the colon.
func fieldName(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < 33 || s[i] > 126 || s[i] == ':' {
			return false
		}
	}
	return true
}

// Validate says whether the message can be sent as it is: nil, or an error wrapping
// ErrMessage.
func (m Message) Validate() error {
	_, err := m.build()
	return err
}
