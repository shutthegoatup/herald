package email

import "fmt"

// A result's names are its text form, as in JSON, so a stored or logged result reads as
// what it says and not as a number.

func (o Outcome) MarshalText() ([]byte, error) {
	if o < Accepted || o > Invalid {
		return nil, fmt.Errorf("email: no text for %v", o)
	}
	return []byte(o.String()), nil
}

func (o *Outcome) UnmarshalText(text []byte) error {
	return unmarshalText(o, Accepted, Invalid, text)
}

func (s Step) MarshalText() ([]byte, error) {
	if s < StepNone || s > StepMessage {
		return nil, fmt.Errorf("email: no text for %v", s)
	}
	return []byte(s.String()), nil
}

func (s *Step) UnmarshalText(text []byte) error {
	return unmarshalText(s, StepNone, StepMessage, text)
}

func (c Cause) MarshalText() ([]byte, error) {
	if c < CauseUnknown || c > CauseMessage {
		return nil, fmt.Errorf("email: no text for Cause(%d)", int(c))
	}
	return []byte(c.String()), nil
}

func (c *Cause) UnmarshalText(text []byte) error {
	return unmarshalText(c, CauseUnknown, CauseMessage, text)
}

// MarshalText gives the status as RFC 3463 writes it, such as 5.1.1: empty for none.
func (s Status) MarshalText() ([]byte, error) {
	if s == (Status{}) {
		return []byte{}, nil
	}
	return []byte(s.String()), nil
}

func (s *Status) UnmarshalText(text []byte) error {
	if len(text) == 0 {
		*s = Status{}
		return nil
	}
	v, ok := ParseStatus(string(text))
	if !ok || v.String() != string(text) {
		return fmt.Errorf("email: %q is no status", text)
	}
	*s = v
	return nil
}

func unmarshalText[T interface {
	~int
	fmt.Stringer
}](v *T, first, last T, text []byte) error {
	for c := first; c <= last; c++ {
		if c.String() == string(text) {
			*v = c
			return nil
		}
	}
	return fmt.Errorf("email: %q is no %T", text, *v)
}
