package herald

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/engine"
	"github.com/shutthegoatup/herald/sms"
)

// TextEvent is what a provider said came of a text, or of a number, as a provider's
// package, such as [github.com/shutthegoatup/herald/twilio], reads it from a callback.
type TextEvent struct {
	// Provider names the provider, such as "twilio".
	Provider string
	// Key identifies the event within the provider: one sent again, with the same Key, is
	// stored once.
	Key  string
	Kind sms.EventKind
	// Message is the text the event is of, if herald sent it and the provider named it; zero
	// otherwise, as for a recipient's reply.
	Message TextID
	// ProviderID is the provider's id of the text, such as Twilio's SID: it finds the text
	// when Message is zero, and settles an unknown text under it. An event that names the text
	// by it alone finds no text the provider's answer isn't yet recorded for, and does nothing;
	// one naming Message waits for the record. One naming an id another text holds does nothing.
	ProviderID string
	// Number is the number the event is of, in E.164 form: a status's recipient, a reply's
	// sender. An event of a text to another number is stored, and does nothing.
	Number string
	// ProviderStatus is the provider's own word for the status, such as Twilio's undelivered.
	ProviderStatus string
	// Code is the provider's error code, if it gave one.
	Code int
	// Detail is what the provider said.
	Detail string
	// OccurredAt is when the provider says the event happened; zero if it didn't, as
	// Twilio doesn't. herald orders events as they come.
	OccurredAt time.Time
	// Payload is the callback as the provider's package keeps it, with the event: its body
	// as sent, or the fields of it herald reads.
	Payload []byte
}

// TextEventID identifies a stored text event.
type TextEventID uuid.UUID

// ParseTextEventID parses the text form of a TextEventID.
func ParseTextEventID(s string) (TextEventID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return TextEventID{}, fmt.Errorf("%w: %w", ErrInvalidID, err)
	}
	return TextEventID(id), nil
}

func (id TextEventID) String() string { return uuid.UUID(id).String() }

func (id TextEventID) MarshalText() ([]byte, error) { return uuid.UUID(id).MarshalText() }

func (id *TextEventID) UnmarshalText(b []byte) error {
	if err := (*uuid.UUID)(id).UnmarshalText(b); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidID, err)
	}
	return nil
}

// AppliedTextEvent is an event OnEventApplied is told of.
type AppliedTextEvent struct {
	ID   TextEventID
	Kind sms.EventKind
	// Message and Tenant are the text's; zero for an event of the number alone, as an opt-in.
	Message        TextID
	Tenant         Tenant
	Number         string
	ProviderID     string
	ProviderStatus string
	Code           int
	Detail         string
	// State is the text's state after the event. An event never moves a text back, and the
	// first final word, delivered or undelivered, stands.
	State TextState
	// Suppressed is the reason the event newly suppressed the number for; "" if none.
	Suppressed TextSuppressionReason
	// Unsuppressed is the reason an opt-in cleared, TextSuppressedOptedOut; "" if none was
	// held. The number may still be suppressed for another reason.
	Unsuppressed TextSuppressionReason
}

func validTextEventKind(k sms.EventKind) bool {
	switch k {
	case sms.EventSent, sms.EventDelivered, sms.EventUndeliverable, sms.EventUnreachable, sms.EventSuspectNumber,
		sms.EventFiltered, sms.EventOptedOut, sms.EventOptedIn, sms.EventFailed, sms.EventOther:
		return true
	}
	return false
}

// RecordEvent stores the event and queues it to be applied, together, and says whether it
// was new, as Mailer.RecordEvent: false is one stored before, which does nothing.
func (t *Texter) RecordEvent(ctx context.Context, ev TextEvent) (bool, error) {
	if t.events == nil {
		return false, ErrNoEventQueue
	}
	number := strings.TrimSpace(ev.Number)
	if ev.Provider == "" || ev.Key == "" || !sms.ValidNumber(number) || !validTextEventKind(ev.Kind) {
		return false, fmt.Errorf("%w: Provider, Key, an E.164 Number and a known Kind are required", ErrInvalidEvent)
	}
	params := dbsqlc.InsertSMSEventParams{
		ID: uuid.NewV7(), Provider: ev.Provider, Key: ev.Key, Kind: dbsqlc.SmsEventKind(ev.Kind),
		Recipient: number, Status: ev.ProviderStatus, Detail: ev.Detail, Payload: ev.Payload, RunID: uuid.NewV7(), Now: t.clock(),
	}
	if params.Payload == nil {
		params.Payload = []byte{}
	}
	if ev.Message != (TextID{}) {
		params.SmsID = (*uuid.UUID)(&ev.Message)
	}
	if ev.ProviderID != "" {
		params.ProviderID = &ev.ProviderID
	}
	if ev.Code != 0 {
		c := int32(ev.Code) //nolint:gosec // a provider's error code
		params.Code = &c
	}
	if !ev.OccurredAt.IsZero() {
		params.OccurredAt = &ev.OccurredAt
	}
	return engine.Record(ctx, t.inTx,
		func(ctx context.Context, tx pgx.Tx) (bool, error) {
			return t.queries.InsertSMSEvent(ctx, t.on(tx), params)
		},
		func(ctx context.Context, tx pgx.Tx) error {
			return t.events.Enqueue(ctx, tx, []Run{{ID: RunID(params.RunID)}})
		})
}

// TextEventApplier applies a Texter's recorded events, for the workers of
// TexterConfig.EventQueue. It is a Deliverer.
type TextEventApplier struct{ t *Texter }

// EventApplier returns what applies the Texter's recorded events, for the workers of its
// TexterConfig.EventQueue.
func (t *Texter) EventApplier() *TextEventApplier { return &TextEventApplier{t: t} }

// suspectNumbers is how many texts to one number may be suspect within suspectWindow, with
// none delivered since, before it is suppressed.
const (
	suspectNumbers = 3
	suspectWindow  = 7 * 24 * time.Hour
)

// Attempt applies the run's event, if it hasn't been. An error is herald's own: see
// FaultWait.
func (a *TextEventApplier) Attempt(ctx context.Context, run RunID) (Next, error) {
	next, err := engine.ApplyEvent(ctx, a.t.inTx, textEvents{a.t}, uuid.UUID(run))
	return nextOf(next), err
}

// Abandon gives up on the runs' events, as their queue did: they stay stored, as
// abandoned, until pruned, and change nothing.
func (a *TextEventApplier) Abandon(ctx context.Context, runs ...RunID) error {
	t := a.t
	ids := make([]uuid.UUID, len(runs))
	for i, r := range runs {
		ids[i] = uuid.UUID(r)
	}
	return engine.AbandonEvents(ctx, ids,
		func(ctx context.Context, ids []uuid.UUID) ([]uuid.UUID, error) {
			return t.queries.QueuedSMSEventRuns(ctx, t.conn(), ids)
		},
		func(ctx context.Context, r uuid.UUID) error {
			return t.queries.AbandonSMSEvent(ctx, t.conn(), dbsqlc.AbandonSMSEventParams{RunID: r, Now: t.clock()})
		})
}

// textEvents is the Texter's events, to the engine.
type textEvents struct{ t *Texter }

// textApplying is what applying an event did: its result, the text it found, whether it
// counts towards suppressing a suspect number, or how long to wait to apply it.
type textApplying struct {
	result dbsqlc.SmsEventResult
	text   *uuid.UUID
	counts bool
	wait   time.Duration
}

var _ engine.Events[dbsqlc.LockSMSEventRow, textApplying] = textEvents{}

func (e textEvents) LockEvent(ctx context.Context, tx pgx.Tx, run uuid.UUID) (dbsqlc.LockSMSEventRow, bool, error) {
	ev, err := e.t.queries.LockSMSEvent(ctx, e.t.on(tx), dbsqlc.LockSMSEventParams{RunID: run, Now: e.t.clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return dbsqlc.LockSMSEventRow{}, false, nil
	}
	return ev, err == nil, err
}

func (e textEvents) Apply(ctx context.Context, tx pgx.Tx, ev dbsqlc.LockSMSEventRow) (textApplying, time.Duration, error) {
	applied, err := e.t.applyEvent(ctx, tx, ev)
	return applied, applied.wait, err
}

func (e textEvents) MarkApplied(ctx context.Context, tx pgx.Tx, ev dbsqlc.LockSMSEventRow, applied textApplying) error {
	return e.t.queries.ApplySMSEvent(ctx, e.t.on(tx), dbsqlc.ApplySMSEventParams{
		ID: ev.ID, SmsID: applied.text, Counts: applied.counts, Now: ev.Now, Result: applied.result,
	})
}

// textRank orders a text's states as events move it: never back, and the first final word,
// delivered or undelivered, stands. A text the provider has news of was accepted, so an
// unknown one ranks with a queued one, lowest.
func textRank(s dbsqlc.SmsState) int {
	switch s {
	case dbsqlc.SmsStateAccepted:
		return 1
	case dbsqlc.SmsStateSent:
		return 2
	case dbsqlc.SmsStateDelivered, dbsqlc.SmsStateUndelivered:
		return 3
	}
	return 0
}

// textOutcome is where an event of a kind leaves a text.
func textOutcome(k dbsqlc.SmsEventKind) (dbsqlc.SmsState, *dbsqlc.SmsEventKind) {
	switch k {
	case dbsqlc.SmsEventKindSent:
		return dbsqlc.SmsStateSent, nil
	case dbsqlc.SmsEventKindDelivered:
		return dbsqlc.SmsStateDelivered, nil
	case dbsqlc.SmsEventKindOther:
		return dbsqlc.SmsStateAccepted, nil
	}
	return dbsqlc.SmsStateUndelivered, &k
}

// lockTextFor locks the text the event names, by herald's id or else the provider's.
func (t *Texter) lockTextFor(ctx context.Context, q templated, ev dbsqlc.LockSMSEventRow) (dbsqlc.LockSMSForEventRow, bool, error) {
	var row dbsqlc.LockSMSForEventRow
	var err error
	switch {
	case ev.SmsID != nil:
		row, err = t.queries.LockSMSForEvent(ctx, q, *ev.SmsID)
	case ev.ProviderID != nil:
		var r dbsqlc.LockSMSByProviderIDRow
		r, err = t.queries.LockSMSByProviderID(ctx, q, ev.ProviderID)
		row = dbsqlc.LockSMSForEventRow(r)
	default:
		return row, false, nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return row, false, nil
	}
	return row, err == nil, err
}

// applyEvent applies the event to its text and its number, holding both.
func (t *Texter) applyEvent(ctx context.Context, tx pgx.Tx, ev dbsqlc.LockSMSEventRow) (textApplying, error) {
	q := t.on(tx)
	left := func(r dbsqlc.SmsEventResult) (textApplying, error) { return textApplying{result: r}, nil }
	if ev.Kind == dbsqlc.SmsEventKindOptedIn {
		return t.applyOpt(ctx, tx, ev, nil)
	}
	row, found, err := t.lockTextFor(ctx, q, ev)
	if err != nil {
		return textApplying{}, err
	}
	if !found {
		if ev.Kind == dbsqlc.SmsEventKindOptedOut {
			return t.applyOpt(ctx, tx, ev, nil)
		}
		return left(dbsqlc.SmsEventResultUnmatched)
	}
	if row.Recipient != ev.Recipient {
		return left(dbsqlc.SmsEventResultMismatched)
	}
	mismatched, err := t.otherProviderID(ctx, q, ev, row)
	if err != nil {
		return textApplying{}, err
	}
	if mismatched {
		return left(dbsqlc.SmsEventResultMismatched)
	}
	switch row.State {
	case dbsqlc.SmsStateQueued:
		if row.SendingAt != nil {
			// The provider answered and the answer isn't recorded yet: apply the event after it.
			return textApplying{wait: eventSendWait}, nil
		}
		return textApplying{result: dbsqlc.SmsEventResultUnsent, text: &row.ID}, nil
	case dbsqlc.SmsStateFailed:
		return textApplying{result: dbsqlc.SmsEventResultUnsent, text: &row.ID}, nil
	}
	if ev.Kind == dbsqlc.SmsEventKindOptedOut {
		return t.applyOpt(ctx, tx, ev, &row)
	}
	if err := t.queries.LockSMSNumber(ctx, q, row.Recipient); err != nil {
		return textApplying{}, err
	}
	state, err := t.moveText(ctx, q, ev, row)
	if err != nil {
		return textApplying{}, err
	}
	if ev.Kind == dbsqlc.SmsEventKindOther && state == row.State {
		return textApplying{result: dbsqlc.SmsEventResultIgnored, text: &row.ID}, nil
	}

	var reason dbsqlc.SmsSuppressionReason
	counts := ev.Kind == dbsqlc.SmsEventKindSuspectNumber
	switch ev.Kind {
	case dbsqlc.SmsEventKindUndeliverable:
		reason = dbsqlc.SmsSuppressionReasonUndeliverable
	case dbsqlc.SmsEventKindSuspectNumber:
		// The query counts the other texts' suspect events; this text counts once.
		others, err := t.queries.SuspectSMSNumbers(ctx, q, dbsqlc.SuspectSMSNumbersParams{
			Recipient: row.Recipient, SmsID: &row.ID, Since: ev.Now.Add(-suspectWindow),
		})
		if err != nil {
			return textApplying{}, err
		}
		if others+1 >= suspectNumbers {
			reason = dbsqlc.SmsSuppressionReasonSuspectNumber
		}
	case dbsqlc.SmsEventKindDelivered:
		if _, err := t.queries.ClearSMSSuppression(ctx, q, dbsqlc.ClearSMSSuppressionParams{
			Number: row.Recipient, Reason: dbsqlc.SmsSuppressionReasonSuspectNumber,
		}); err != nil {
			return textApplying{}, err
		}
	}
	suppressed, err := t.suppressBy(ctx, q, ev, row.Recipient, &row.ID, reason)
	if err != nil {
		return textApplying{}, err
	}
	applied := t.appliedOf(ev, &row, state)
	applied.Suppressed = suppressed
	if err := t.tellApplied(ctx, tx, applied); err != nil {
		return textApplying{}, err
	}
	return textApplying{result: dbsqlc.SmsEventResultApplied, text: &row.ID, counts: counts}, nil
}

// otherProviderID says whether the event names the text by a provider's id another text
// holds, or that isn't the one the text holds: the provider's word is of another text.
func (t *Texter) otherProviderID(ctx context.Context, q templated, ev dbsqlc.LockSMSEventRow, row dbsqlc.LockSMSForEventRow) (bool, error) {
	switch {
	case ev.ProviderID == nil:
		return false, nil
	case row.ProviderID != nil:
		return *row.ProviderID != *ev.ProviderID, nil
	}
	return t.queries.SMSProviderIDTaken(ctx, q, dbsqlc.SMSProviderIDTakenParams{ProviderID: ev.ProviderID, ID: row.ID})
}

// moveText settles the text by the event, if it moves it on, and returns its state after.
func (t *Texter) moveText(ctx context.Context, q templated, ev dbsqlc.LockSMSEventRow, row dbsqlc.LockSMSForEventRow) (dbsqlc.SmsState, error) {
	to, undelivered := textOutcome(ev.Kind)
	if textRank(to) <= textRank(row.State) {
		return row.State, nil
	}
	if err := t.queries.SettleSMSByEvent(ctx, q, dbsqlc.SettleSMSByEventParams{
		ID: row.ID, State: to, Undelivered: undelivered, ProviderID: ev.ProviderID, Now: ev.Now,
	}); err != nil {
		return "", err
	}
	return to, nil
}

// applyOpt applies an opt-out or an opt-in to its number, and an opt-out to the text it
// names, if any, unless the number has since opted the other way.
func (t *Texter) applyOpt(ctx context.Context, tx pgx.Tx, ev dbsqlc.LockSMSEventRow, row *dbsqlc.LockSMSForEventRow) (textApplying, error) {
	q := t.on(tx)
	if err := t.queries.LockSMSNumber(ctx, q, ev.Recipient); err != nil {
		return textApplying{}, err
	}
	out := ev.Kind == dbsqlc.SmsEventKindOptedOut
	other := dbsqlc.SmsEventKindOptedOut
	if out {
		other = dbsqlc.SmsEventKindOptedIn
	}
	newer, err := t.queries.NewerSMSOpt(ctx, q, dbsqlc.NewerSMSOptParams{Recipient: ev.Recipient, Kind: other, ReceivedAt: ev.ReceivedAt})
	if err != nil {
		return textApplying{}, err
	}
	var state dbsqlc.SmsState
	var text *uuid.UUID
	if row != nil {
		text = &row.ID
		if state, err = t.moveText(ctx, q, ev, *row); err != nil {
			return textApplying{}, err
		}
	}
	applied := t.appliedOf(ev, row, state)
	switch {
	case newer:
	case out:
		if applied.Suppressed, err = t.suppressBy(ctx, q, ev, ev.Recipient, text, dbsqlc.SmsSuppressionReasonOptedOut); err != nil {
			return textApplying{}, err
		}
	default:
		n, err := t.queries.ClearSMSSuppression(ctx, q, dbsqlc.ClearSMSSuppressionParams{
			Number: ev.Recipient, Reason: dbsqlc.SmsSuppressionReasonOptedOut,
		})
		if err != nil {
			return textApplying{}, err
		}
		if n > 0 {
			applied.Unsuppressed = TextSuppressedOptedOut
		}
	}
	if err := t.tellApplied(ctx, tx, applied); err != nil {
		return textApplying{}, err
	}
	return textApplying{result: dbsqlc.SmsEventResultApplied, text: text}, nil
}

// suppressBy suppresses the number for the reason, if one, and says if it newly did.
func (t *Texter) suppressBy(ctx context.Context, q templated, ev dbsqlc.LockSMSEventRow, number string, text *uuid.UUID, reason dbsqlc.SmsSuppressionReason) (TextSuppressionReason, error) {
	if reason == "" {
		return "", nil
	}
	detail := ev.Detail
	if detail == "" {
		detail = ev.Status
	}
	n, err := t.queries.SuppressSMSNumber(ctx, q, dbsqlc.SuppressSMSNumberParams{
		Number: number, Reason: reason, SmsID: text, Detail: detail, Now: &ev.Now,
	})
	if err != nil || n == 0 {
		return "", err
	}
	return TextSuppressionReason(reason), nil
}

func (t *Texter) appliedOf(ev dbsqlc.LockSMSEventRow, row *dbsqlc.LockSMSForEventRow, state dbsqlc.SmsState) AppliedTextEvent {
	a := AppliedTextEvent{
		ID: TextEventID(ev.ID), Kind: sms.EventKind(ev.Kind), Number: ev.Recipient, ProviderStatus: ev.Status, Detail: ev.Detail,
		State: TextState(state),
	}
	if row != nil {
		a.Message, a.Tenant = TextID(row.ID), Tenant(row.Tenant)
	}
	if ev.ProviderID != nil {
		a.ProviderID = *ev.ProviderID
	}
	if ev.Code != nil {
		a.Code = int(*ev.Code)
	}
	return a
}

func (t *Texter) tellApplied(ctx context.Context, tx pgx.Tx, a AppliedTextEvent) error {
	if t.hooks.OnEventApplied == nil {
		return nil
	}
	return t.hooks.OnEventApplied(ctx, tx, a)
}

// TextEventResult says what applying a stored text event did. One of no text herald has is
// never listed, so has no constant.
type TextEventResult string

const (
	// TextResultPending is an event not yet applied.
	TextResultPending TextEventResult = ""
	// TextResultApplied changed or confirmed its text or number, and OnEventApplied was told.
	TextResultApplied TextEventResult = "applied"
	// TextResultMismatched named another number than its text's, and did nothing.
	TextResultMismatched TextEventResult = "mismatched"
	// TextResultUnsent was of a text not sent, or failed, and did nothing.
	TextResultUnsent TextEventResult = "unsent"
	// TextResultIgnored was of a kind herald doesn't act on, or told nothing new.
	TextResultIgnored TextEventResult = "ignored"
	// TextResultAbandoned is an event its queue gave up on applying.
	TextResultAbandoned TextEventResult = "abandoned"
)

// StoredTextEvent is an event as herald stored it, and what applying it did.
type StoredTextEvent struct {
	ID             TextEventID
	Provider       string
	Kind           sms.EventKind
	Number         string
	ProviderID     string
	ProviderStatus string
	Code           int
	Detail         string
	// OccurredAt is when the provider says it happened; zero if it didn't say.
	OccurredAt time.Time
	ReceivedAt time.Time
	// AppliedAt is when it was applied, or given up on; zero while it is pending.
	AppliedAt time.Time
	Result    TextEventResult
	// Payload is the event as the provider sent it.
	Payload []byte
}

// Events returns every event stored of the tenant's text, in the order they came,
// whatever each did. It returns ErrNotFound for a text that doesn't exist, and none for
// one with no events.
func (t *Texter) Events(ctx context.Context, tenant Tenant, id TextID) ([]StoredTextEvent, error) {
	if _, err := t.queries.GetSMS(ctx, t.conn(), dbsqlc.GetSMSParams{Tenant: string(tenant), ID: uuid.UUID(id)}); errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	}
	rows, err := t.queries.ListSMSEvents(ctx, t.conn(), dbsqlc.ListSMSEventsParams{Tenant: string(tenant), ID: uuid.UUID(id)})
	if err != nil {
		return nil, err
	}
	events := make([]StoredTextEvent, len(rows))
	for i, r := range rows {
		e := StoredTextEvent{
			ID: TextEventID(r.ID), Provider: r.Provider, Kind: sms.EventKind(r.Kind), Number: r.Recipient,
			ProviderStatus: r.Status, Detail: r.Detail, ReceivedAt: r.ReceivedAt, Payload: r.Payload,
		}
		if r.ProviderID != nil {
			e.ProviderID = *r.ProviderID
		}
		if r.Code != nil {
			e.Code = int(*r.Code)
		}
		if r.OccurredAt != nil {
			e.OccurredAt = *r.OccurredAt
		}
		if r.AppliedAt != nil {
			e.AppliedAt = *r.AppliedAt
		}
		if r.Result != nil {
			e.Result = TextEventResult(*r.Result)
		}
		events[i] = e
	}
	return events, nil
}
