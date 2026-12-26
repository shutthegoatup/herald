package email

import (
	"fmt"
	"regexp"
	"strconv"
)

// Status is an RFC 3463 enhanced status code, such as 5.1.1: class.subject.detail.
type Status struct {
	Class, Subject, Detail int
}

// statusPattern is RFC 3463 §2's class.subject.detail, at the start of a reply's text, as
// RFC 2034 §4 places it: anchored, so an address such as [52.4.10.2] later in the text
// isn't read as one.
var statusPattern = regexp.MustCompile(`^([245])\.(\d{1,3})\.(\d{1,3})(?:\s|$)`)

// ParseStatus reads the enhanced status code at the start of s, as an SMTP reply's text or a
// bounce's diagnostic carries it.
func ParseStatus(s string) (Status, bool) {
	m := statusPattern.FindStringSubmatch(s)
	if m == nil {
		return Status{}, false
	}
	class, _ := strconv.Atoi(m[1])
	subject, _ := strconv.Atoi(m[2])
	detail, _ := strconv.Atoi(m[3])
	return Status{Class: class, Subject: subject, Detail: detail}, true
}

func (s Status) String() string { return fmt.Sprintf("%d.%d.%d", s.Class, s.Subject, s.Detail) }

// Permanent says the status is a permanent failure, class 5 (RFC 3463 §3.1).
func (s Status) Permanent() bool { return s.Class == 5 }

// Cause is what a failure says about the address it was sent to.
type Cause int

const (
	// CauseUnknown says nothing about the address, such as 5.0.0 or 4.0.0.
	CauseUnknown Cause = iota
	// CauseAddress is a mailbox or domain that doesn't exist or no longer takes mail:
	// stop sending to it.
	CauseAddress
	// CauseMailbox is a mailbox that exists but can't take mail now, such as a full one.
	CauseMailbox
	// CauseTransient is a failure of the network, a server or the route that may clear.
	CauseTransient
	// CausePolicy is a refusal for the sender's reputation, authentication or rate: the
	// sender's problem, never a reason to stop sending to the address.
	CausePolicy
	// CauseMessage is a fault in the message itself, such as its size or content: the
	// sender's to fix.
	CauseMessage
)

func (c Cause) String() string {
	switch c {
	case CauseAddress:
		return "address"
	case CauseMailbox:
		return "mailbox"
	case CauseTransient:
		return "transient"
	case CausePolicy:
		return "policy"
	case CauseMessage:
		return "message"
	default:
		return "unknown"
	}
}

// Cause says what the status means for the address, by RFC 3463 §3's subjects. A mailbox
// that is full (X.2.2) is CauseMailbox whatever its class: §3.3 asks for it to be treated
// as transient, though servers often send it as 5.2.2.
func (s Status) Cause() Cause {
	if s.Class == 2 {
		return CauseUnknown
	}
	switch s.Subject {
	case 1: // addressing
		switch s.Detail {
		case 1, 2, 3, 6, 10: // bad mailbox, bad system, bad syntax, moved, null MX (RFC 7505)
			if s.Permanent() {
				return CauseAddress
			}
			return CauseTransient
		case 7, 8: // bad sender's mailbox syntax, bad sender's system address
			return CausePolicy
		}
	case 2: // mailbox
		switch s.Detail {
		case 1: // mailbox disabled
			if s.Permanent() {
				return CauseAddress
			}
			return CauseMailbox
		case 2: // mailbox full
			return CauseMailbox
		case 3: // message longer than the mailbox allows
			return CauseMessage
		}
	case 3: // mail system
		if s.Detail == 4 { // message too big for the system
			return CauseMessage
		}
		return CauseTransient
	case 4: // network and routing
		if s.Permanent() && s.Detail == 4 { // unable to route: no such domain
			return CauseAddress
		}
		return CauseTransient
	case 6: // message content or media
		return CauseMessage
	case 7: // security or policy
		if s.Permanent() && (s.Detail == 17 || s.Detail == 18) { // owner changed (RFC 7293)
			return CauseAddress
		}
		return CausePolicy
	}
	return CauseUnknown
}

// replyStatusPattern finds an enhanced status code that follows a reply code of its class,
// as in "550 5.1.1 user unknown" or "550-5.1.1", and not one anywhere in the text, such as
// in an address or a version.
var replyStatusPattern = regexp.MustCompile(`(?:^|[^\d.])([245])\d\d[ -]"?([245]\.\d{1,3}\.\d{1,3})(?:[^\d.]|$)`)

// ReplyStatus finds the enhanced status code of the first SMTP reply quoted in text, as a
// provider's account of a bounce quotes the receiving server's.
func ReplyStatus(text string) (Status, bool) {
	for _, m := range replyStatusPattern.FindAllStringSubmatch(text, -1) {
		if m[1] == m[2][:1] {
			return ParseStatus(m[2])
		}
	}
	return Status{}, false
}
