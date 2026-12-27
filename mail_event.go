package herald

import (
	"context"
	"errors"
	"fmt"
	"net/mail"
	"slices"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/engine"
)

// EmailEvent is what a relay said came of an email after accepting it, as a provider's
// package, such as [github.com/shutthegoatup/herald/smtp2go], reads it from a callback.
type EmailEvent struct {
	// Provider names the relay's provider, such as "smtp2go".
	Provider string
	// Key identifies the event within the provider: one sent again, with the same Key, is
	// stored once.
	Key  string
	Kind EmailEventKind
	// Email is the email the event is of, if herald sent it; zero if the provider named
	// none herald could read.
	Email EmailID
	// Recipient is the address the event is of. An event of an email to another address is
	// stored, and does nothing.
	Recipient string
	// Status is the event's enhanced status code, if it gave one.
	Status email.Status
	// Detail is what the provider said, such as a bounce's reply.
	Detail string
	// ProviderSuppressed says the provider stopped sending to the recipient on this event.
	// Its word is final, as a relay that won't send to the address won't: herald suppresses
	// the address too, as SuppressedProvider, unless the event suppresses it for a reason
	// as lasting, until the provider's EventReactivated.
	ProviderSuppressed bool
	// OccurredAt is when the provider says the event happened; zero if it didn't. herald
	// orders an email's events as they come, not by it, but for the provider's own word on
	// whether it sends to the address, which its clock orders.
	OccurredAt time.Time
	// Payload is the callback's body as the provider sent it, kept with the event.
	Payload []byte
}

// EmailEventKind is what an event says came of an email.
type EmailEventKind string

const (
	EventDelivered EmailEventKind = "delivered"
	// EventHardBounce is a bounce the provider took to be permanent. A full mailbox
	// (X.2.2) is applied as a soft bounce whatever the provider called it, and one for
	// the sender's reputation (email.CausePolicy) suppresses nothing.
	EventHardBounce EmailEventKind = "hard_bounce"
	// EventSoftBounce is a bounce the provider took to be temporary. Soft bounces of three
	// emails to an address within a week, with none delivered since, suppress it.
	EventSoftBounce EmailEventKind = "soft_bounce"
	// EventComplaint is the recipient marking the email as spam. It applies to an email
	// the provider accepted whatever came of it after, the provider's rejection included.
	EventComplaint EmailEventKind = "complaint"
	// EventRejected is the provider refusing to deliver an email it accepted. It fails the
	// email. It suppresses the address as SuppressedProvider if ProviderSuppressed says the
	// provider refused it for its own suppression, and otherwise as rejected unless for the
	// sender's reputation.
	EventRejected EmailEventKind = "rejected"
	// EventUnsubscribed is the recipient unsubscribing through the provider. herald keeps
	// it and tells OnEventApplied: what unsubscribing means is the application's.
	EventUnsubscribed EmailEventKind = "unsubscribed"
	// EventReactivated is the provider lifting its own suppression of the recipient: it
	// is of the address, not an email, and clears the suppression herald holds on the
	// provider's word alone, SuppressedProvider. herald's own, as a hard bounce, stay.
	EventReactivated EmailEventKind = "reactivated"
	// EventOther is an event herald keeps and doesn't act on, as one of a type it doesn't
	// know.
	EventOther EmailEventKind = "other"
)

func (k EmailEventKind) valid() bool {
	switch k {
	case EventDelivered, EventHardBounce, EventSoftBounce, EventComplaint, EventRejected, EventUnsubscribed,
		EventReactivated, EventOther:
		return true
	}
	return false
}

// EmailBounce says how a bounced email bounced.
type EmailBounce string

const (
	// BounceSoft is a temporary bounce, which a later delivery replaces.
	BounceSoft EmailBounce = "soft"
	BounceHard EmailBounce = "hard"
)

// EmailEventID identifies a stored event.
type EmailEventID uuid.UUID

// ParseEmailEventID parses the text form of an EmailEventID.
func ParseEmailEventID(s string) (EmailEventID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return EmailEventID{}, fmt.Errorf("%w: %w", ErrInvalidID, err)
	}
	return EmailEventID(id), nil
}

func (id EmailEventID) String() string { return uuid.UUID(id).String() }

func (id EmailEventID) MarshalText() ([]byte, error) { return uuid.UUID(id).MarshalText() }

func (id *EmailEventID) UnmarshalText(b []byte) error {
	if err := (*uuid.UUID)(id).UnmarshalText(b); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidID, err)
	}
	return nil
}

// AppliedEvent is an event OnEventApplied is told of.
type AppliedEvent struct {
	ID   EmailEventID
	Kind EmailEventKind
	// Email and Tenant are the email's; zero for an event of the address alone, as a
	// reactivation.
	Email     EmailID
	Tenant    Tenant
	Recipient string
	Status    email.Status
	Detail    string
	// State is the email's state after the event. An event never moves an email back:
	// the worst outcome stands, a complaint over a bounce, a hard bounce over a delivery,
	// a delivery over a soft bounce.
	State EmailState
	// Suppressed is the reason the event newly suppressed the address for, its own before
	// the provider's; "" if it suppressed it for none it wasn't already.
	Suppressed SuppressionReason
	// Unsuppressed is the reason a reactivation cleared, SuppressedProvider; "" if herald
	// held none. The address may still be suppressed for another reason.
	Unsuppressed SuppressionReason
}

// ErrNoEventQueue is a RecordEvent on a Mailer with no MailerConfig.EventQueue.
var ErrNoEventQueue = errors.New("herald: MailerConfig.EventQueue is required to record events")

// ErrInvalidEvent is an event that can't be stored as it is.
var ErrInvalidEvent = errors.New("herald: invalid email event")

// RecordEvent stores the event and queues it to be applied, together, and says whether it
// was new: false is one stored before, which does nothing. A provider's callback handler
// calls it, and answers the provider once it returns: an error is herald's own, which the
// provider should be asked to send again.
func (m *Mailer) RecordEvent(ctx context.Context, ev EmailEvent) (bool, error) {
	if m.events == nil {
		return false, ErrNoEventQueue
	}
	if ev.Provider == "" || ev.Key == "" || !ev.Kind.valid() {
		return false, fmt.Errorf("%w: Provider, Key and a known Kind are required", ErrInvalidEvent)
	}
	recipient := ev.Recipient
	if a, err := mail.ParseAddress(ev.Recipient); err == nil {
		recipient = address(a.Address)
	} else {
		recipient = strings.ToLower(strings.TrimSpace(recipient))
	}
	params := dbsqlc.InsertEmailEventParams{
		ID: uuid.NewV7(), Provider: ev.Provider, Key: ev.Key, Kind: dbsqlc.EmailEventKind(ev.Kind),
		Recipient: recipient, Detail: ev.Detail, Payload: ev.Payload, RunID: uuid.NewV7(), Now: m.clock(),
		ProviderSuppressed: ev.ProviderSuppressed,
	}
	if params.Payload == nil {
		params.Payload = []byte{}
	}
	if ev.Email != (EmailID{}) {
		params.EmailID = (*uuid.UUID)(&ev.Email)
	}
	if ev.Status != (email.Status{}) {
		st := ev.Status.String()
		params.Status = &st
	}
	if !ev.OccurredAt.IsZero() {
		params.OccurredAt = &ev.OccurredAt
	}
	return engine.Record(ctx, m.inTx,
		func(ctx context.Context, tx pgx.Tx) (bool, error) {
			return m.queries.InsertEmailEvent(ctx, m.on(tx), params)
		},
		func(ctx context.Context, tx pgx.Tx) error {
			return m.events.Enqueue(ctx, tx, []Run{{ID: RunID(params.RunID)}})
		})
}

// EventApplier applies a Mailer's recorded events, for the workers of
// MailerConfig.EventQueue. It is a Deliverer.
type EventApplier struct{ m *Mailer }

// EventApplier returns what applies the Mailer's recorded events, for the workers of its
// MailerConfig.EventApplier.
func (m *Mailer) EventApplier() *EventApplier { return &EventApplier{m: m} }

// eventSendWait is how long an event of an email whose send is still being recorded
// waits to be applied: the record follows the relay's answer at once, unless it failed.
const eventSendWait = 30 * time.Second

// softBounces is how many emails to one address may soft-bounce within softBounceWindow,
// with none delivered since, before it is suppressed.
const (
	softBounces      = 3
	softBounceWindow = 7 * 24 * time.Hour
)

// Attempt applies the run's event, if it hasn't been. An error is herald's own: see
// FaultWait.
func (e *EventApplier) Attempt(ctx context.Context, run RunID) (Next, error) {
	next, err := engine.ApplyEvent(ctx, e.m.inTx, mailEvents{e.m}, uuid.UUID(run))
	return nextOf(next), err
}

// Abandon gives up on the runs' events, as their queue did: they stay stored, as
// abandoned, until pruned, and change nothing.
func (e *EventApplier) Abandon(ctx context.Context, runs ...RunID) error {
	m := e.m
	ids := make([]uuid.UUID, len(runs))
	for i, r := range runs {
		ids[i] = uuid.UUID(r)
	}
	return engine.AbandonEvents(ctx, ids,
		func(ctx context.Context, ids []uuid.UUID) ([]uuid.UUID, error) {
			return m.queries.QueuedEmailEventRuns(ctx, m.conn(), ids)
		},
		func(ctx context.Context, r uuid.UUID) error {
			return m.queries.AbandonEmailEvent(ctx, m.conn(), dbsqlc.AbandonEmailEventParams{RunID: r, Now: m.clock()})
		})
}

// mailEvents is the Mailer's events, to the engine.
type mailEvents struct{ m *Mailer }

var _ engine.Events[dbsqlc.LockEmailEventRow, applying] = mailEvents{}

func (e mailEvents) LockEvent(ctx context.Context, tx pgx.Tx, run uuid.UUID) (dbsqlc.LockEmailEventRow, bool, error) {
	ev, err := e.m.queries.LockEmailEvent(ctx, e.m.on(tx), dbsqlc.LockEmailEventParams{RunID: run, Now: e.m.clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return dbsqlc.LockEmailEventRow{}, false, nil
	}
	return ev, err == nil, err
}

func (e mailEvents) Apply(ctx context.Context, tx pgx.Tx, ev dbsqlc.LockEmailEventRow) (applying, time.Duration, error) {
	applied, err := e.m.applyEvent(ctx, tx, ev)
	return applied, applied.wait, err
}

func (e mailEvents) MarkApplied(ctx context.Context, tx pgx.Tx, ev dbsqlc.LockEmailEventRow, applied applying) error {
	return e.m.queries.ApplyEmailEvent(ctx, e.m.on(tx), dbsqlc.ApplyEmailEventParams{
		ID: ev.ID, Kind: applied.kind, Counts: applied.counts, Now: ev.Now, Result: applied.result,
	})
}

// outcome is where an event leaves an email: its state, bounce and failure.
type outcome struct {
	state   dbsqlc.EmailState
	bounce  *dbsqlc.EmailBounce
	failure *dbsqlc.EmailFailure
}

// rank orders outcomes from best to worst: an event moves an email only towards worse.
func (o outcome) rank() int {
	switch o.state {
	case dbsqlc.EmailStateBounced:
		if *o.bounce == dbsqlc.EmailBounceSoft {
			return 1
		}
		return 3
	case dbsqlc.EmailStateDelivered:
		return 2
	case dbsqlc.EmailStateFailed:
		return 3
	case dbsqlc.EmailStateComplained:
		return 4
	default:
		return 0
	}
}

func ptr[T any](v T) *T { return &v }

// applying is what applying an event did: its result and its kind as applied, or how long
// to wait to apply it.
type applying struct {
	result dbsqlc.EmailEventResult
	kind   dbsqlc.EmailEventKind
	// counts says a soft bounce counts towards suppressing the address.
	counts bool
	wait   time.Duration
}

// applyEvent applies the event to its email, holding both.
func (m *Mailer) applyEvent(ctx context.Context, tx pgx.Tx, ev dbsqlc.LockEmailEventRow) (applying, error) {
	q := m.on(tx)
	left := func(r dbsqlc.EmailEventResult) (applying, error) { return applying{result: r, kind: ev.Kind}, nil }
	if ev.Kind == dbsqlc.EmailEventKindReactivated {
		return m.applyReactivation(ctx, tx, ev)
	}
	if ev.EmailID == nil {
		return left(dbsqlc.EmailEventResultUnmatched)
	}
	row, err := m.queries.LockEmailForEvent(ctx, q, *ev.EmailID)
	if errors.Is(err, pgx.ErrNoRows) {
		return left(dbsqlc.EmailEventResultUnmatched)
	}
	if err != nil {
		return applying{}, err
	}
	if row.Recipient != ev.Recipient {
		return left(dbsqlc.EmailEventResultMismatched)
	}
	switch row.State {
	case dbsqlc.EmailStateQueued:
		if row.SendingAt != nil {
			// The relay answered and the answer isn't recorded yet: apply the event after it.
			return applying{wait: eventSendWait}, nil
		}
		return left(dbsqlc.EmailEventResultUnsent)
	case dbsqlc.EmailStateFailed:
		// Never accepted, so the person never had it, or rejected by the provider since:
		// then only a complaint can still come of it, and it is the person's word.
		if ev.Kind != dbsqlc.EmailEventKindComplaint || row.AcceptedAt == nil {
			return left(dbsqlc.EmailEventResultUnsent)
		}
	}
	if ev.Kind == dbsqlc.EmailEventKindOther && !ev.ProviderSuppressed {
		return left(dbsqlc.EmailEventResultIgnored)
	}
	// Events of the address's other emails count its soft bounces and suppress it: one at a
	// time, or concurrent bounces would each count without the others.
	if err := m.queries.LockEmailAddress(ctx, q, row.Recipient); err != nil {
		return applying{}, err
	}
	var status email.Status
	if ev.Status != nil {
		status, _ = email.ParseStatus(*ev.Status)
	}
	cause := status.Cause()
	kind := ev.Kind
	if kind == dbsqlc.EmailEventKindHardBounce && cause == email.CauseMailbox {
		kind = dbsqlc.EmailEventKindSoftBounce
	}

	was := outcome{state: row.State, bounce: row.Bounce}
	to := was
	var reason dbsqlc.EmailSuppressionReason
	switch kind {
	case dbsqlc.EmailEventKindDelivered:
		to = outcome{state: dbsqlc.EmailStateDelivered}
	case dbsqlc.EmailEventKindHardBounce:
		to = outcome{state: dbsqlc.EmailStateBounced, bounce: ptr(dbsqlc.EmailBounceHard)}
		if cause != email.CausePolicy {
			reason = dbsqlc.EmailSuppressionReasonHardBounce
		}
	case dbsqlc.EmailEventKindSoftBounce:
		to = outcome{state: dbsqlc.EmailStateBounced, bounce: ptr(dbsqlc.EmailBounceSoft)}
	case dbsqlc.EmailEventKindComplaint:
		to = outcome{state: dbsqlc.EmailStateComplained}
		reason = dbsqlc.EmailSuppressionReasonComplaint
	case dbsqlc.EmailEventKindRejected:
		to = outcome{state: dbsqlc.EmailStateFailed, failure: ptr(dbsqlc.EmailFailureRejected)}
		if cause != email.CausePolicy {
			reason = dbsqlc.EmailSuppressionReasonRejected
		}
	}
	// An unknown email ranks lowest, so any event that settles anything settles it.
	if to.rank() > was.rank() {
		if err := m.queries.SettleEmailByEvent(ctx, q, dbsqlc.SettleEmailByEventParams{
			ID: row.ID, State: to.state, Bounce: to.bounce, Failure: to.failure, Now: ev.Now,
		}); err != nil {
			return applying{}, err
		}
	} else {
		to = was
	}

	counts := kind == dbsqlc.EmailEventKindSoftBounce && cause != email.CausePolicy
	if counts {
		// The query counts the other emails' applied bounces; this email counts once.
		others, err := m.queries.SoftBouncedEmails(ctx, q, dbsqlc.SoftBouncedEmailsParams{
			Recipient: row.Recipient, EmailID: &row.ID, Since: ev.Now.Add(-softBounceWindow),
		})
		if err != nil {
			return applying{}, err
		}
		if others+1 >= softBounces {
			reason = dbsqlc.EmailSuppressionReasonSoftBounces
		}
	}
	if kind == dbsqlc.EmailEventKindDelivered {
		if err := m.queries.ClearSoftBounceSuppression(ctx, q, row.Recipient); err != nil {
			return applying{}, err
		}
	}
	if ev.ProviderSuppressed && reason == dbsqlc.EmailSuppressionReasonRejected {
		// The provider's rejection is its word alone, which its reactivation takes back.
		reason = dbsqlc.EmailSuppressionReasonProvider
	}
	reasons := []dbsqlc.EmailSuppressionReason{reason}
	// The provider's word outlasts a suppression that a delivery clears.
	if ev.ProviderSuppressed && (reason == "" || reason == dbsqlc.EmailSuppressionReasonSoftBounces) {
		reasons = append(reasons, dbsqlc.EmailSuppressionReasonProvider)
	}
	if slices.Contains(reasons, dbsqlc.EmailSuppressionReasonProvider) {
		reactivated, err := m.newerProviderWord(ctx, q, ev, false)
		if err != nil {
			return applying{}, err
		}
		if reactivated {
			reasons = slices.DeleteFunc(reasons, func(r dbsqlc.EmailSuppressionReason) bool { return r == dbsqlc.EmailSuppressionReasonProvider })
		}
	}
	var suppressed SuppressionReason
	for _, r := range reasons {
		if r == "" {
			continue
		}
		n, err := m.queries.SuppressEmailAddress(ctx, q, dbsqlc.SuppressEmailAddressParams{
			Address: row.Recipient, Reason: r, EmailID: &row.ID, Detail: ev.Detail, Now: &ev.Now,
		})
		if err != nil {
			return applying{}, err
		}
		if n > 0 && suppressed == "" {
			suppressed = SuppressionReason(r)
		}
	}
	if m.hooks.OnEventApplied != nil {
		applied := AppliedEvent{
			ID: EmailEventID(ev.ID), Kind: EmailEventKind(kind), Email: EmailID(row.ID), Tenant: Tenant(row.Tenant),
			Recipient: row.Recipient, Status: status, Detail: ev.Detail, State: EmailState(to.state), Suppressed: suppressed,
		}
		if err := m.hooks.OnEventApplied(ctx, tx, applied); err != nil {
			return applying{}, err
		}
	}
	return applying{result: dbsqlc.EmailEventResultApplied, kind: kind, counts: counts}, nil
}

// newerProviderWord says whether the provider has since said otherwise of the event's
// address, by its own clock: stopped sending to it since a reactivation, or reactivated it
// since it stopped. An event of no time is the provider's latest word.
func (m *Mailer) newerProviderWord(ctx context.Context, q templated, ev dbsqlc.LockEmailEventRow, reactivation bool) (bool, error) {
	if ev.OccurredAt == nil {
		return false, nil
	}
	if reactivation {
		return m.queries.NewerProviderSuppression(ctx, q, dbsqlc.NewerProviderSuppressionParams{
			Recipient: ev.Recipient, Provider: ev.Provider, OccurredAt: ev.OccurredAt,
		})
	}
	return m.queries.NewerReactivation(ctx, q, dbsqlc.NewerReactivationParams{
		Recipient: ev.Recipient, Provider: ev.Provider, OccurredAt: ev.OccurredAt,
	})
}

// applyReactivation clears the address's suppression on the provider's word, whatever email
// the event names, unless the provider has stopped sending to it again since.
func (m *Mailer) applyReactivation(ctx context.Context, tx pgx.Tx, ev dbsqlc.LockEmailEventRow) (applying, error) {
	q := m.on(tx)
	if err := m.queries.LockEmailAddress(ctx, q, ev.Recipient); err != nil {
		return applying{}, err
	}
	suppressed, err := m.newerProviderWord(ctx, q, ev, true)
	if err != nil {
		return applying{}, err
	}
	var n int64
	if !suppressed {
		if n, err = m.queries.ClearProviderSuppression(ctx, q, ev.Recipient); err != nil {
			return applying{}, err
		}
	}
	if m.hooks.OnEventApplied != nil {
		applied := AppliedEvent{ID: EmailEventID(ev.ID), Kind: EventReactivated, Recipient: ev.Recipient, Detail: ev.Detail}
		if n > 0 {
			applied.Unsuppressed = SuppressedProvider
		}
		if err := m.hooks.OnEventApplied(ctx, tx, applied); err != nil {
			return applying{}, err
		}
	}
	return applying{result: dbsqlc.EmailEventResultApplied, kind: ev.Kind}, nil
}

// EmailEventResult says what applying a stored event did. A stored event of no email
// herald has, unmatched, is never listed, so has no constant.
type EmailEventResult string

const (
	// ResultPending is an event not yet applied.
	ResultPending EmailEventResult = ""
	// ResultApplied changed or confirmed its email, and OnEventApplied was told.
	ResultApplied EmailEventResult = "applied"
	// ResultMismatched named another address than its email's, and did nothing.
	ResultMismatched EmailEventResult = "mismatched"
	// ResultUnsent was of an email not sent, or failed, and did nothing.
	ResultUnsent EmailEventResult = "unsent"
	// ResultIgnored was of a kind herald doesn't act on.
	ResultIgnored EmailEventResult = "ignored"
	// ResultAbandoned is an event its queue gave up on applying.
	ResultAbandoned EmailEventResult = "abandoned"
)

// StoredEmailEvent is an event as herald stored it, and what applying it did.
type StoredEmailEvent struct {
	ID       EmailEventID
	Provider string
	// Kind is the event's kind as applied: a hard bounce of a full mailbox is applied as soft.
	Kind      EmailEventKind
	Recipient string
	Status    email.Status
	Detail    string
	// ProviderSuppressed says the provider stopped sending to the recipient on it.
	ProviderSuppressed bool
	// OccurredAt is when the provider says it happened; zero if it didn't say.
	OccurredAt time.Time
	ReceivedAt time.Time
	// AppliedAt is when it was applied, or given up on; zero while it is pending.
	AppliedAt time.Time
	Result    EmailEventResult
	// Payload is the event as the provider sent it.
	Payload []byte
}

// EmailEvents returns every event stored of the tenant's email, in the order they came,
// whatever each did: a bounce and the complaint after it are both there, though the
// email's State is only the worst of them. It returns ErrNotFound for an email that
// doesn't exist, and none for one with no events.
func (m *Mailer) EmailEvents(ctx context.Context, tenant Tenant, id EmailID) ([]StoredEmailEvent, error) {
	if _, err := m.queries.GetEmail(ctx, m.conn(), dbsqlc.GetEmailParams{Tenant: string(tenant), ID: uuid.UUID(id)}); errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	}
	rows, err := m.queries.ListEmailEvents(ctx, m.conn(), dbsqlc.ListEmailEventsParams{Tenant: string(tenant), ID: uuid.UUID(id)})
	if err != nil {
		return nil, err
	}
	events := make([]StoredEmailEvent, len(rows))
	for i, r := range rows {
		e := StoredEmailEvent{
			ID: EmailEventID(r.ID), Provider: r.Provider, Kind: EmailEventKind(r.Kind), Recipient: r.Recipient,
			Detail: r.Detail, ProviderSuppressed: r.ProviderSuppressed, ReceivedAt: r.ReceivedAt, Payload: r.Payload,
		}
		if r.Status != nil {
			e.Status, _ = email.ParseStatus(*r.Status)
		}
		if r.OccurredAt != nil {
			e.OccurredAt = *r.OccurredAt
		}
		if r.AppliedAt != nil {
			e.AppliedAt = *r.AppliedAt
		}
		if r.Result != nil {
			e.Result = EmailEventResult(*r.Result)
		}
		events[i] = e
	}
	return events, nil
}
