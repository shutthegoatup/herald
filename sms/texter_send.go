package sms

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/engine"
	"github.com/shutthegoatup/herald/internal/store"
)

var (
	// errLost is the error of a text whose send was marked and whose answer never came.
	errLost = errors.New("herald: the text was sent and its answer was lost")
	// errQueueGaveUp is the error of a text its queue gave up on.
	errQueueGaveUp = errors.New("herald: the queue gave up on the text")
)

// SendOptions are a Texter.Send's choices; none yet: a text's NotAfter is its message's,
// which the provider is told.
type SendOptions struct{}

// Send stores the text for its one recipient, msg.To, and queues it to be sent, in the
// Texter's transaction when it is bound to one by With. Its ID is the ID, whatever
// msg.ID says, and msg.NotAfter, if set, is when it fails as expired unsent. An error
// wrapping ErrMessage is a message that can't be sent as it is, and ErrInvalidTenant a
// tenant that isn't one.
func (t *Texter) Send(ctx context.Context, tenant herald.Tenant, msg Message, _ SendOptions) (ID, error) {
	if !store.ValidTenant(tenant) {
		return ID{}, herald.ErrInvalidTenant
	}
	id := uuid.NewV7()
	msg.ID = id.String()
	if err := msg.Validate(); err != nil {
		return ID{}, err
	}
	var notAfter *time.Time
	if !msg.NotAfter.IsZero() {
		notAfter = &msg.NotAfter
	}
	run := uuid.NewV7()
	err := t.db.InTx(ctx, func(tx pgx.Tx) error {
		if err := t.queries.InsertSMS(ctx, t.db.On(tx), dbsqlc.InsertSMSParams{
			ID: id, Tenant: string(tenant), Recipient: msg.To, Body: msg.Body, RunID: run,
			NotAfter: notAfter, Now: t.db.Clock(),
		}); err != nil {
			return err
		}
		return t.queue.Enqueue(ctx, tx, []herald.Run{{ID: herald.RunID(run)}})
	})
	if err != nil {
		return ID{}, err
	}
	return ID(id), nil
}

// Attempt makes the run's send, if its text is due, its recipient isn't suppressed and the
// provider isn't held, and records what came of it, as email.Mailer.Attempt: the send is marked,
// and the mark committed, before the provider is asked, so a text is sent at most once
// whatever crashes. Call it on a Texter on herald's pool, not one bound by With.
func (t *Texter) Attempt(ctx context.Context, run herald.RunID) (herald.Next, error) {
	return engine.New(textSends{t}, engine.Config{
		InTx: t.db.InTx, SendLimit: t.sendLimit, Grace: t.grace,
		LostAfter: t.sendLimit + max(t.grace, 0) + engine.SendSlack,
		Retry:     t.retry, Record: store.Outlive, RecordTries: store.RecordTries,
	}).Attempt(ctx, uuid.UUID(run))
}

// textSends is the Texter's texts, to the send engine.
type textSends struct{ t *Texter }

var _ engine.Channel[dbsqlc.LockSMSToSendRow, SettledMessage, Result] = textSends{}

func (s textSends) LockToSend(ctx context.Context, tx pgx.Tx, run uuid.UUID) (engine.Pending[dbsqlc.LockSMSToSendRow, SettledMessage], bool, error) {
	t := s.t
	row, err := t.queries.LockSMSToSend(ctx, t.db.On(tx), dbsqlc.LockSMSToSendParams{RunID: run, Now: t.db.Clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return engine.Pending[dbsqlc.LockSMSToSendRow, SettledMessage]{}, false, nil
	}
	if err != nil {
		return engine.Pending[dbsqlc.LockSMSToSendRow, SettledMessage]{}, false, err
	}
	return engine.Pending[dbsqlc.LockSMSToSendRow, SettledMessage]{
		ID: row.ID, Attempts: row.Attempts, SendingAt: row.SendingAt, Answer: row.Answer,
		NotAfter: row.NotAfter, Suppressed: row.Suppressed, NextAttemptAt: row.NextAttemptAt,
		HeldUntil: row.HeldUntil, Now: row.Now, Message: row,
		Of: SettledMessage{ID: ID(row.ID), Tenant: herald.Tenant(row.Tenant), Recipient: row.Recipient},
	}, true, nil
}

func (s textSends) MarkSending(ctx context.Context, tx pgx.Tx, id uuid.UUID, now time.Time) error {
	return s.t.queries.MarkSMSSending(ctx, s.t.db.On(tx), dbsqlc.MarkSMSSendingParams{ID: id, Now: &now})
}

func (s textSends) Send(ctx context.Context, row dbsqlc.LockSMSToSendRow) Result {
	msg := Message{ID: row.ID.String(), To: row.Recipient, Body: row.Body}
	if row.NotAfter != nil {
		msg.NotAfter = *row.NotAfter
	}
	return s.t.sender.Send(ctx, msg)
}

func (textSends) Cancelled(ctx context.Context) Result {
	return Result{Outcome: Cancelled, Err: context.Cause(ctx)}
}

// Verdict reads the provider's answer: a failure that is the provider's or the account's
// holds every text, whatever the answer was.
func (textSends) Verdict(res Result) engine.Verdict {
	switch {
	case res.Outcome == Accepted:
		return engine.Accepted
	case res.Outcome == Cancelled:
		return engine.Cancelled
	case res.Outcome == Invalid:
		return engine.Invalid
	// An answer that may have been taken is never sent again, whoever's fault it was.
	case res.Outcome == Unknown:
		return engine.Unknown
	case res.Provider:
		return engine.Hold
	case res.Outcome == Deferred:
		return engine.Retry
	case res.Outcome == Rejected, res.Outcome == Refused:
		return engine.Failed
	}
	return engine.Unknown
}

func (textSends) Lost() Result { return Result{Err: errLost} }

func (textSends) Err(res Result) error { return res.Err }

func (s textSends) LockSent(ctx context.Context, tx pgx.Tx, id uuid.UUID, sendingAt time.Time) (engine.Sent[SettledMessage], bool, error) {
	t := s.t
	row, err := t.queries.LockSMSSent(ctx, t.db.On(tx), dbsqlc.LockSMSSentParams{ID: id, SendingAt: &sendingAt, Now: t.db.Clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return engine.Sent[SettledMessage]{}, false, nil
	}
	if err != nil {
		return engine.Sent[SettledMessage]{}, false, err
	}
	return engine.Sent[SettledMessage]{
		ID: row.ID, Attempts: row.Attempts, Unknown: row.State == dbsqlc.SmsStateUnknown, Now: row.Now,
		Of: SettledMessage{ID: ID(row.ID), Tenant: herald.Tenant(row.Tenant), Recipient: row.Recipient},
	}, true, nil
}

func (s textSends) KeepAnswer(ctx context.Context, id uuid.UUID, sendingAt time.Time, res Result) {
	t := s.t
	answer, err := json.Marshal(answerOf(res))
	if err == nil {
		err = t.queries.StoreSMSAnswer(ctx, t.db.Conn(), dbsqlc.StoreSMSAnswerParams{ID: id, SendingAt: &sendingAt, Answer: answer})
	}
	if err != nil {
		t.logger.ErrorContext(ctx, "herald: a text's answer couldn't be kept, and the send will be taken for lost", "text", ID(id), "error", err)
	}
}

func (textSends) ReadAnswer(answer []byte) (Result, error) { return answerFrom(answer) }

func (s textSends) Accept(ctx context.Context, tx pgx.Tx, sent engine.Sent[SettledMessage], attempts int32, res Result) error {
	t := s.t
	q := t.db.On(tx)
	if err := t.settleText(ctx, q, settleParams(sent.ID, dbsqlc.SmsStateAccepted, nil, attempts, sent.Now, res)); err != nil {
		return err
	}
	ended, err := t.queries.SMSProviderAccepted(ctx, q)
	if err != nil {
		return err
	}
	if len(ended) == 0 || t.hooks.OnProviderRecovered == nil {
		return nil
	}
	spell := ended[0]
	p := Hold{Holds: int(spell.Holds), Err: spell.LastError}
	if spell.HeldUntil != nil {
		p.HeldUntil = *spell.HeldUntil
	}
	if spell.HeldSince != nil {
		p.HeldSince = *spell.HeldSince
	}
	return t.hooks.OnProviderRecovered(ctx, tx, p)
}

func (s textSends) Requeue(ctx context.Context, tx pgx.Tx, sent engine.Sent[SettledMessage], attempts int32, at time.Time, res Result) error {
	p := settleParams(sent.ID, dbsqlc.SmsStateQueued, nil, attempts, sent.Now, res)
	p.NextAttemptAt = at
	return s.t.settleText(ctx, s.t.db.On(tx), p)
}

func (s textSends) Clear(ctx context.Context, tx pgx.Tx, id uuid.UUID, now, at time.Time, res Result) error {
	p := settleParams(id, dbsqlc.SmsStateQueued, nil, 0, now, res)
	return s.t.queries.ClearSMSSending(ctx, s.t.db.On(tx), dbsqlc.ClearSMSSendingParams{
		ID: id, NextAttemptAt: at, Status: p.Status, Code: p.Code, Error: p.Error, Now: now,
	})
}

// HoldProvider holds the provider after a send it couldn't take for the account's sake:
// the text is sent again once the hold is over, counting nothing.
func (s textSends) HoldProvider(ctx context.Context, tx pgx.Tx, id uuid.UUID, now time.Time, res Result) (time.Time, error) {
	t := s.t
	h, err := t.queries.HoldSMSProvider(ctx, t.db.On(tx), dbsqlc.HoldSMSProviderParams{Now: now, Base: engine.HoldBase, Most: engine.MaxHold, LastError: store.ErrorText(res.Err)})
	if err != nil {
		return time.Time{}, err
	}
	if err := s.Clear(ctx, tx, id, now, h.HeldUntil, res); err != nil {
		return time.Time{}, err
	}
	if h.Began && t.hooks.OnProviderHeld != nil {
		if err := t.hooks.OnProviderHeld(ctx, tx, Hold{HeldUntil: h.HeldUntil, HeldSince: now, Holds: 1, Err: store.ErrorText(res.Err)}); err != nil {
			return time.Time{}, err
		}
	}
	return h.HeldUntil, nil
}

func (s textSends) Fail(ctx context.Context, tx pgx.Tx, outcome SettledMessage, id uuid.UUID, attempts int32, now time.Time, why engine.Why, res *Result) (runErr, err error) {
	t := s.t
	var r Result
	if res != nil {
		r = *res
		outcome.Err = r.Err
	}
	var f Failure
	switch why {
	case engine.Expired:
		f = FailureExpired
	case engine.Suppressed:
		f = FailureSuppressed
	case engine.BadMessage:
		f = FailureInvalid
	case engine.Exhausted:
		f = FailureExhausted
	case engine.Refused:
		f = FailureRefused
		if r.Outcome == Rejected {
			f = FailureRejected
			if reason, ok := suppressionFor(r.Cause); ok {
				if _, err := t.queries.SuppressSMSNumber(ctx, t.db.On(tx), dbsqlc.SuppressSMSNumberParams{
					Number: outcome.Recipient, Reason: reason, SmsID: &id, Detail: store.ErrorText(r.Err), Now: &now,
				}); err != nil {
					return nil, err
				}
			}
		}
	}
	failure := dbsqlc.SmsFailure(f)
	if err := t.settleText(ctx, t.db.On(tx), settleParams(id, dbsqlc.SmsStateFailed, &failure, attempts, now, r)); err != nil {
		return nil, err
	}
	outcome.State, outcome.Failure = StateFailed, f
	if t.hooks.OnFailed != nil {
		if err := t.hooks.OnFailed(ctx, tx, outcome); err != nil {
			return nil, err
		}
	}
	return fmt.Errorf("herald: the text failed as %s: %w", f, cmp.Or(r.Err, errors.New(string(f)))), nil
}

// suppressionFor is how a number rejected for cause is suppressed: an opt-out until the
// recipient opts back in, a number that can't take texts for good.
func suppressionFor(c Cause) (dbsqlc.SmsSuppressionReason, bool) {
	switch c {
	case CauseOptedOut:
		return dbsqlc.SmsSuppressionReasonOptedOut, true
	case CauseNumber:
		return dbsqlc.SmsSuppressionReasonUndeliverable, true
	}
	return "", false
}

func (s textSends) SettleUnknown(ctx context.Context, tx pgx.Tx, outcome SettledMessage, id uuid.UUID, attempts int32, now time.Time, res Result) error {
	t := s.t
	if err := t.settleText(ctx, t.db.On(tx), settleParams(id, dbsqlc.SmsStateUnknown, nil, attempts, now, res)); err != nil {
		return err
	}
	if t.hooks.OnUnknown == nil {
		return nil
	}
	outcome.State, outcome.Err = StateUnknown, res.Err
	return t.hooks.OnUnknown(ctx, tx, outcome)
}

// settleText records a send's outcome, scheduling a text accepted or unknown to be looked up.
func (t *Texter) settleText(ctx context.Context, q dbsqlc.DBTX, p dbsqlc.SettleSMSParams) error {
	if p.State == dbsqlc.SmsStateAccepted || p.State == dbsqlc.SmsStateUnknown {
		p.LookupAt = t.lookupAt(p.Now, 0)
	}
	return t.queries.SettleSMS(ctx, q, p)
}

func settleParams(id uuid.UUID, state dbsqlc.SmsState, failure *dbsqlc.SmsFailure, attempts int32, now time.Time, res Result) dbsqlc.SettleSMSParams {
	p := dbsqlc.SettleSMSParams{ID: id, State: state, Failure: failure, Attempts: attempts, NextAttemptAt: now, Now: now}
	if res.ID != "" {
		p.ProviderID = &res.ID
	}
	if res.Status != 0 {
		s := int32(res.Status) //nolint:gosec // an HTTP status
		p.Status = &s
	}
	if res.Code != 0 {
		c := int32(res.Code) //nolint:gosec // a provider's error code
		p.Code = &c
	}
	if res.Err != nil {
		e := res.Err.Error()
		p.Error = &e
	}
	return p
}

// storedAnswer is a send's answer as the text keeps it until it is recorded.
type storedAnswer struct {
	Outcome  Outcome `json:"outcome"`
	Provider bool    `json:"provider,omitzero"`
	Cause    Cause   `json:"cause,omitzero"`
	ID       string  `json:"id,omitzero"`
	Status   int     `json:"status,omitzero"`
	Code     int     `json:"code,omitzero"`
	Err      string  `json:"error,omitzero"`
}

func answerOf(r Result) storedAnswer {
	return storedAnswer{Outcome: r.Outcome, Provider: r.Provider, Cause: r.Cause, ID: r.ID, Status: r.Status, Code: r.Code, Err: store.ErrorText(r.Err)}
}

func answerFrom(b []byte) (Result, error) {
	var a storedAnswer
	if err := json.Unmarshal(b, &a); err != nil {
		return Result{}, fmt.Errorf("herald: reading a text's kept answer: %w", err)
	}
	r := Result{Outcome: a.Outcome, Provider: a.Provider, Cause: a.Cause, ID: a.ID, Status: a.Status, Code: a.Code}
	if a.Err != "" {
		r.Err = errors.New(a.Err)
	}
	return r, nil
}

// Abandon settles the runs' texts, those still queued on those runs, as email.Mailer.Abandon: one
// whose send was marked becomes unknown; the rest fail as abandoned.
func (t *Texter) Abandon(ctx context.Context, runs ...herald.RunID) error {
	if len(runs) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, len(runs))
	for i, r := range runs {
		ids[i] = uuid.UUID(r)
	}
	queued, err := t.queries.QueuedSMSRuns(ctx, t.db.Conn(), ids)
	if err != nil {
		return err
	}
	var errs []error
	for _, r := range queued {
		err := t.db.InTx(ctx, func(tx pgx.Tx) error {
			gaveUp := errQueueGaveUp.Error()
			row, err := t.queries.AbandonSMS(ctx, t.db.On(tx), dbsqlc.AbandonSMSParams{RunID: r, Error: &gaveUp, Now: t.db.Clock(), LookupAfter: t.lookupAfter[0]})
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
			outcome := SettledMessage{ID: ID(row.ID), Tenant: herald.Tenant(row.Tenant), Recipient: row.Recipient, Err: errQueueGaveUp}
			if row.State == dbsqlc.SmsStateUnknown {
				outcome.State = StateUnknown
				if t.hooks.OnUnknown != nil {
					return t.hooks.OnUnknown(ctx, tx, outcome)
				}
				return nil
			}
			outcome.State, outcome.Failure = StateFailed, FailureAbandoned
			if t.hooks.OnFailed != nil {
				return t.hooks.OnFailed(ctx, tx, outcome)
			}
			return nil
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("herald: abandoning text run %v: %w", herald.RunID(r), err))
		}
	}
	return errors.Join(errs...)
}

// Text is a stored text and what came of it.
type StoredMessage struct {
	ID        ID
	Tenant    herald.Tenant
	Recipient string
	State     State
	// Failure says why a failed text failed; "" otherwise.
	Failure Failure
	// Undelivered says why an undelivered text wasn't; "" otherwise.
	Undelivered EventKind
	// Attempts counts the sends the provider answered about.
	Attempts      int
	NextAttemptAt time.Time
	// NotAfter is when it stops being worth sending; zero for never.
	NotAfter time.Time
	// Sending says a send is under way, or, for an unknown text, was made and its answer lost.
	Sending bool
	// ProviderID is the provider's id of an accepted text, such as Twilio's SID.
	ProviderID string
	// Status and Code are the last send's answer: see Result.
	Status, Code int
	// Error is the last send's error, if it failed.
	Error      string
	CreatedAt  time.Time
	UpdatedAt  time.Time
	AcceptedAt time.Time
}

// Get returns the tenant's text, or ErrNotFound.
func (t *Texter) Get(ctx context.Context, tenant herald.Tenant, id ID) (StoredMessage, error) {
	row, err := t.queries.GetSMS(ctx, t.db.Conn(), dbsqlc.GetSMSParams{Tenant: string(tenant), ID: uuid.UUID(id)})
	if errors.Is(err, pgx.ErrNoRows) {
		return StoredMessage{}, herald.ErrNotFound
	}
	if err != nil {
		return StoredMessage{}, err
	}
	x := StoredMessage{
		ID: ID(row.ID), Tenant: herald.Tenant(row.Tenant), Recipient: row.Recipient, State: State(row.State),
		Attempts: int(row.Attempts), NextAttemptAt: row.NextAttemptAt, Sending: row.SendingAt != nil,
		CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}
	if row.Failure != nil {
		x.Failure = Failure(*row.Failure)
	}
	if row.Undelivered != nil {
		x.Undelivered = EventKind(*row.Undelivered)
	}
	if row.NotAfter != nil {
		x.NotAfter = *row.NotAfter
	}
	if row.ProviderID != nil {
		x.ProviderID = *row.ProviderID
	}
	if row.Status != nil {
		x.Status = int(*row.Status)
	}
	if row.Code != nil {
		x.Code = int(*row.Code)
	}
	if row.Error != nil {
		x.Error = *row.Error
	}
	if row.AcceptedAt != nil {
		x.AcceptedAt = *row.AcceptedAt
	}
	return x, nil
}
