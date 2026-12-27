package sms

import "fmt"

// A result's names are its text form, as in JSON, so a stored or logged result reads as
// what it says and not as a number. herald stores them, in a send's kept answer: never
// rename one.

func (o Outcome) MarshalText() ([]byte, error) {
	if o < Accepted || o > Invalid {
		return nil, fmt.Errorf("sms: no text for %v", o)
	}
	return []byte(o.String()), nil
}

func (o *Outcome) UnmarshalText(text []byte) error {
	return unmarshalText(o, Accepted, Invalid, text)
}

func (c Cause) MarshalText() ([]byte, error) {
	if c < CauseUnknown || c > CauseNumber {
		return nil, fmt.Errorf("sms: no text for %v", c)
	}
	return []byte(c.String()), nil
}

func (c *Cause) UnmarshalText(text []byte) error {
	return unmarshalText(c, CauseUnknown, CauseNumber, text)
}

func unmarshalText[T ~int](v *T, first, last T, text []byte) error {
	for c := first; c <= last; c++ {
		if s, ok := any(c).(fmt.Stringer); ok && s.String() == string(text) {
			*v = c
			return nil
		}
	}
	return fmt.Errorf("sms: %q is none of %T's names", text, *v)
}
