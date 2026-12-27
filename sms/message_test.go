package sms

import (
	"errors"
	"strings"
	"testing"
)

func TestAMessageMustBeSendable(t *testing.T) {
	t.Parallel()
	ok := Message{ID: "m-1", To: "+447700900123", Body: "hi"}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*Message){
		func(m *Message) { m.ID = "" },
		func(m *Message) { m.ID = "a b" },
		func(m *Message) { m.ID = strings.Repeat("a", 65) },
		func(m *Message) { m.To = "07700900123" },
		func(m *Message) { m.To = "+0447700900" },
		func(m *Message) { m.To = "+44 7700 900123" },
		func(m *Message) { m.Body = "" },
		func(m *Message) { m.Body = "\xff" },
		func(m *Message) { m.Body = strings.Repeat("é", MaxBody+1) },
	} {
		m := ok
		change(&m)
		if err := m.Validate(); !errors.Is(err, ErrMessage) {
			t.Errorf("Validate(%+v) = %v, want ErrMessage", m, err)
		}
	}
	m := ok
	m.Body = strings.Repeat("é", MaxBody)
	if err := m.Validate(); err != nil {
		t.Errorf("a body of MaxBody characters: %v", err)
	}
}

func TestResultsReadAsText(t *testing.T) {
	t.Parallel()
	for o := Accepted; o <= Invalid; o++ {
		text, err := o.MarshalText()
		var back Outcome
		if err != nil || back.UnmarshalText(text) != nil || back != o {
			t.Errorf("%v: %q, %v, back %v", o, text, err, back)
		}
	}
	for c := CauseUnknown; c <= CauseNumber; c++ {
		text, err := c.MarshalText()
		var back Cause
		if err != nil || back.UnmarshalText(text) != nil || back != c {
			t.Errorf("%v: %q, %v, back %v", c, text, err, back)
		}
	}
	if _, err := Outcome(0).MarshalText(); err == nil {
		t.Error("Outcome(0) has a text")
	}
	var o Outcome
	if err := o.UnmarshalText([]byte("Accepted")); err == nil {
		t.Error(`"Accepted" read as an outcome: the names are exact`)
	}
}
