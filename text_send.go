package herald

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/engine"
	"github.com/shutthegoatup/herald/sms"
)

var (
	// errTextLost is the error of a text whose send was marked and whose answer never came.
	errTextLost = errors.New("herald: the text was sent and its answer was lost")
	// errQueueGaveUpOnText is the error of a text its queue gave up on.
	errQueueGaveUpOnText = errors.New("herald: the queue gave up on the text")
)

// TextOptions are a Texter.Send's choices; none yet: a text's NotAfter is its message's,
// which the provider is told.
type TextOptions struct{}

// Send stores the text for its one recipient, msg.To, and queues it to be sent, in the
// Texter's transaction when it is bound to one by With. Its ID is the TextID, whatever
// msg.ID says, and msg.NotAfter, if set, is when it fails as expired unsent. An error
// wrapping sms.ErrMessage is a message that can't be sent as it is, and ErrInvalidTenant a
// tenant that isn't one.
func (t *Texter) Send(ctx context.Context, tenant Tenant, msg sms.Message, _ TextOptions) (TextID, error) {
	if !tenant.valid() {
		return TextID{}, ErrInvalidTenant
	}
	id := uuid.NewV7()
	msg.ID = id.String()
	if err := msg.Validate(); err != nil {
		return TextID{}, err
	}
	var notAfter *time.Time
	if !msg.NotAfter.IsZero() {
		notAfter = &msg.NotAfter
	}
	run := uuid.NewV7()
	err := t.inTx(ctx, func(tx pgx.Tx) error {
		if err := t.queries.InsertSMS(ctx, t.on(tx), dbsqlc.InsertSMSParams{
			ID: id, Tenant: string(tenant), Recipient: msg.To, Body: msg.Body, RunID: run,
			NotAfter: notAfter, Now: t.clock(),
		}); err != nil {
			return err
		}
		return t.queue.Enqueue(ctx, tx, []Run{{ID: RunID(run)}})
	})
	if err != nil {
		return TextID{}, err
	}
	return TextID(id), nil
}

// Attempt makes the run's send, if its text is due, its recipient isn't suppressed and the
// provider isn't held, and records what came of it, as Mailer.Attempt: the send is marked,
// and the mark committed, before the provider is asked, so a text is sent at most once
// whatever crashes. Call it on a Texter on herald's pool, not one bound by With.
func (t *Texter) Attempt(ctx context.Context, run RunID) (Next, error) {
	next, err := engine.New(textSends{t}, engine.Config{
		InTx: t.inTx, SendLimit: t.sendLimit, Grace: t.grace,
		LostAfter: t.sendLimit + max(t.grace, 0) + sendSlack,
		Retry:     t.retry, Record: outlive, RecordTries: recordTries,
	}).Attempt(ctx, uuid.UUID(run))
	return nextOf(next), err
}

// textSends is the Texter's texts, to the send engine.
type textSends struct{ t *Texter }

var _ engine.Channel[dbsqlc.LockSMSToSendRow, SettledText, sms.Result] = textSends{}

func (s textSends) LockToSend(ctx context.Context, tx pgx.Tx, run uuid.UUID) (engine.Pending[dbsqlc.LockSMSToSendRow, SettledText], bool, error) {
	t := s.t
	row, err := t.queries.LockSMSToSend(ctx, t.on(tx), dbsqlc.LockSMSToSendParams{RunID: run, Now: t.clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return engine.Pending[dbsqlc.LockSMSToSendRow, SettledText]{}, false, nil
	}
	if err != nil {
		return engine.Pending[dbsqlc.LockSMSToSendRow, SettledText]{}, false, err
	}
	return engine.Pending[dbsqlc.LockSMSToSendRow, SettledText]{
		ID: row.ID, Attempts: row.Attempts, SendingAt: row.SendingAt, Answer: row.Answer,
		NotAfter: row.NotAfter, Suppressed: row.Suppressed, NextAttemptAt: row.NextAttemptAt,
		HeldUntil: row.HeldUntil, Now: row.Now, Message: row,
		Of: SettledText{ID: TextID(row.ID), Tenant: Tenant(row.Tenant), Recipient: row.Recipient},
	}, true, nil
}

func (s textSends) MarkSending(ctx context.Context, tx pgx.Tx, id uuid.UUID, now time.Time) error {
	return s.t.queries.MarkSMSSending(ctx, s.t.on(tx), dbsqlc.MarkSMSSendingParams{ID: id, Now: &now})
}

func (s textSends) Send(ctx context.Context, row dbsqlc.LockSMSToSendRow) sms.Result {
	msg := sms.Message{ID: row.ID.String(), To: row.Recipient, Body: row.Body}
	if row.NotAfter != nil {
		msg.NotAfter = *row.NotAfter
	}
	return s.t.sender.Send(ctx, msg)
}

func (textSends) Cancelled(ctx context.Context) sms.Result {
	return sms.Result{Outcome: sms.Cancelled, Err: context.Cause(ctx)}
}

// Verdict reads the provider's answer: a failure that is the provider's or the account's
// holds every text, whatever the answer was.
func (textSends) Verdict(res sms.Result) engine.Verdict {
	switch {
	case res.Outcome == sms.Accepted:
		return engine.Accepted
	case res.Outcome == sms.Cancelled:
		return engine.Cancelled
	case res.Outcome == sms.Invalid:
		return engine.Invalid
	// An answer that may have been taken is never sent again, whoever's fault it was.
	case res.Outcome == sms.Unknown:
		return engine.Unknown
	case res.Provider:
		return engine.Hold
	case res.Outcome == sms.Deferred:
		return engine.Retry
	case res.Outcome == sms.Rejected, res.Outcome == sms.Refused:
		return engine.Failed
	}
	return engine.Unknown
}

func (textSends) Lost() sms.Result { return sms.Result{Err: errTextLost} }

func (textSends) Err(res sms.Result) error { return res.Err }

func (s textSends) LockSent(ctx context.Context, tx pgx.Tx, id uuid.UUID, sendingAt time.Time) (engine.Sent[SettledText], bool, error) {
	t := s.t
	row, err := t.queries.LockSMSSent(ctx, t.on(tx), dbsqlc.LockSMSSentParams{ID: id, SendingAt: &sendingAt, Now: t.clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return engine.Sent[SettledText]{}, false, nil
	}
	if err != nil {
		return engine.Sent[SettledText]{}, false, err
	}
	return engine.Sent[SettledText]{
		ID: row.ID, Attempts: row.Attempts, Unknown: row.State == dbsqlc.SmsStateUnknown, Now: row.Now,
		Of: SettledText{ID: TextID(row.ID), Tenant: Tenant(row.Tenant), Recipient: row.Recipient},
	}, true, nil
}

func (s textSends) KeepAnswer(ctx context.Context, id uuid.UUID, sendingAt time.Time, res sms.Result) {
	t := s.t
	answer, err := json.Marshal(textAnswerOf(res))
	if err == nil {
		err = t.queries.StoreSMSAnswer(ctx, t.conn(), dbsqlc.StoreSMSAnswerParams{ID: id, SendingAt: &sendingAt, Answer: answer})
	}
	if err != nil {
		t.logger.ErrorContext(ctx, "herald: a text's answer couldn't be kept, and the send will be taken for lost", "text", TextID(id), "error", err)
	}
}

func (textSends) ReadAnswer(answer []byte) (sms.Result, error) { return textAnswerFrom(answer) }

func (s textSends) Accept(ctx context.Context, tx pgx.Tx, sent engine.Sent[SettledText], attempts int32, res sms.Result) error {
	t := s.t
	q := t.on(tx)
	if err := t.settleText(ctx, q, textSettleParams(sent.ID, dbsqlc.SmsStateAccepted, nil, attempts, sent.Now, res)); err != nil {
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
	p := ProviderHold{Holds: int(spell.Holds), Err: spell.LastError}
	if spell.HeldUntil != nil {
		p.HeldUntil = *spell.HeldUntil
	}
	if spell.HeldSince != nil {
		p.HeldSince = *spell.HeldSince
	}
	return t.hooks.OnProviderRecovered(ctx, tx, p)
}

func (s textSends) Requeue(ctx context.Context, tx pgx.Tx, sent engine.Sent[SettledText], attempts int32, at time.Time, res sms.Result) error {
	p := textSettleParams(sent.ID, dbsqlc.SmsStateQueued, nil, attempts, sent.Now, res)
	p.NextAttemptAt = at
	return s.t.settleText(ctx, s.t.on(tx), p)
}

func (s textSends) Clear(ctx context.Context, tx pgx.Tx, id uuid.UUID, now, at time.Time, res sms.Result) error {
	p := textSettleParams(id, dbsqlc.SmsStateQueued, nil, 0, now, res)
	return s.t.queries.ClearSMSSending(ctx, s.t.on(tx), dbsqlc.ClearSMSSendingParams{
		ID: id, NextAttemptAt: at, Status: p.Status, Code: p.Code, Error: p.Error, Now: now,
	})
}

// HoldProvider holds the provider after a send it couldn't take for the account's sake:
// the text is sent again once the hold is over, counting nothing.
func (s textSends) HoldProvider(ctx context.Context, tx pgx.Tx, id uuid.UUID, now time.Time, res sms.Result) (time.Time, error) {
	t := s.t
	h, err := t.queries.HoldSMSProvider(ctx, t.on(tx), dbsqlc.HoldSMSProviderParams{Now: now, Base: relayHold, Most: maxHold, LastError: errText(res.Err)})
	if err != nil {
		return time.Time{}, err
	}
	if err := s.Clear(ctx, tx, id, now, h.HeldUntil, res); err != nil {
		return time.Time{}, err
	}
	if h.Began && t.hooks.OnProviderHeld != nil {
		if err := t.hooks.OnProviderHeld(ctx, tx, ProviderHold{HeldUntil: h.HeldUntil, HeldSince: now, Holds: 1, Err: errText(res.Err)}); err != nil {
			return time.Time{}, err
		}
	}
	return h.HeldUntil, nil
}

func (s textSends) Fail(ctx context.Context, tx pgx.Tx, outcome SettledText, id uuid.UUID, attempts int32, now time.Time, why engine.Why, res *sms.Result) (runErr, err error) {
	t := s.t
	var r sms.Result
	if res != nil {
		r = *res
		outcome.Err = r.Err
	}
	var f TextFailure
	switch why {
	case engine.Expired:
		f = TextFailureExpired
	case engine.Suppressed:
		f = TextFailureSuppressed
	case engine.BadMessage:
		f = TextFailureInvalid
	case engine.Exhausted:
		f = TextFailureExhausted
	case engine.Refused:
		f = TextFailureRefused
		if r.Outcome == sms.Rejected {
			f = TextFailureRejected
			if reason, ok := suppressionFor(r.Cause); ok {
				if _, err := t.queries.SuppressSMSNumber(ctx, t.on(tx), dbsqlc.SuppressSMSNumberParams{
					Number: outcome.Recipient, Reason: reason, SmsID: &id, Detail: errText(r.Err), Now: &now,
				}); err != nil {
					return nil, err
				}
			}
		}
	}
	failure := dbsqlc.SmsFailure(f)
	if err := t.settleText(ctx, t.on(tx), textSettleParams(id, dbsqlc.SmsStateFailed, &failure, attempts, now, r)); err != nil {
		return nil, err
	}
	outcome.State, outcome.Failure = TextFailed, f
	if t.hooks.OnTextFailed != nil {
		if err := t.hooks.OnTextFailed(ctx, tx, outcome); err != nil {
			return nil, err
		}
	}
	return fmt.Errorf("herald: the text failed as %s: %w", f, cmpErr(r.Err, errors.New(string(f)))), nil
}

// suppressionFor is how a number rejected for cause is suppressed: an opt-out until the
// recipient opts back in, a number that can't take texts for good.
func suppressionFor(c sms.Cause) (dbsqlc.SmsSuppressionReason, bool) {
	switch c {
	case sms.CauseOptedOut:
		return dbsqlc.SmsSuppressionReasonOptedOut, true
	case sms.CauseNumber:
		return dbsqlc.SmsSuppressionReasonUndeliverable, true
	}
	return "", false
}

func (s textSends) SettleUnknown(ctx context.Context, tx pgx.Tx, outcome SettledText, id uuid.UUID, attempts int32, now time.Time, res sms.Result) error {
	t := s.t
	if err := t.settleText(ctx, t.on(tx), textSettleParams(id, dbsqlc.SmsStateUnknown, nil, attempts, now, res)); err != nil {
		return err
	}
	if t.hooks.OnTextUnknown == nil {
		return nil
	}
	outcome.State, outcome.Err = TextUnknown, res.Err
	return t.hooks.OnTextUnknown(ctx, tx, outcome)
}

// settleText records a send's outcome, scheduling a text accepted or unknown to be looked up.
func (t *Texter) settleText(ctx context.Context, q templated, p dbsqlc.SettleSMSParams) error {
	if p.State == dbsqlc.SmsStateAccepted || p.State == dbsqlc.SmsStateUnknown {
		p.LookupAt = t.lookupAt(p.Now, 0)
	}
	return t.queries.SettleSMS(ctx, q, p)
}

func textSettleParams(id uuid.UUID, state dbsqlc.SmsState, failure *dbsqlc.SmsFailure, attempts int32, now time.Time, res sms.Result) dbsqlc.SettleSMSParams {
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

// textAnswer is a send's answer as the text keeps it until it is recorded.
type textAnswer struct {
	Outcome  sms.Outcome `json:"outcome"`
	Provider bool        `json:"provider,omitzero"`
	Cause    sms.Cause   `json:"cause,omitzero"`
	ID       string      `json:"id,omitzero"`
	Status   int         `json:"status,omitzero"`
	Code     int         `json:"code,omitzero"`
	Err      string      `json:"error,omitzero"`
}

func textAnswerOf(r sms.Result) textAnswer {
	return textAnswer{Outcome: r.Outcome, Provider: r.Provider, Cause: r.Cause, ID: r.ID, Status: r.Status, Code: r.Code, Err: errText(r.Err)}
}

func textAnswerFrom(b []byte) (sms.Result, error) {
	var a textAnswer
	if err := json.Unmarshal(b, &a); err != nil {
		return sms.Result{}, fmt.Errorf("herald: reading a text's kept answer: %w", err)
	}
	r := sms.Result{Outcome: a.Outcome, Provider: a.Provider, Cause: a.Cause, ID: a.ID, Status: a.Status, Code: a.Code}
	if a.Err != "" {
		r.Err = errors.New(a.Err)
	}
	return r, nil
}

// Abandon settles the runs' texts, those still queued on those runs, as Mailer.Abandon: one
// whose send was marked becomes unknown; the rest fail as abandoned.
func (t *Texter) Abandon(ctx context.Context, runs ...RunID) error {
	if len(runs) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, len(runs))
	for i, r := range runs {
		ids[i] = uuid.UUID(r)
	}
	queued, err := t.queries.QueuedSMSRuns(ctx, t.conn(), ids)
	if err != nil {
		return err
	}
	var errs []error
	for _, r := range queued {
		err := t.inTx(ctx, func(tx pgx.Tx) error {
			gaveUp := errQueueGaveUpOnText.Error()
			row, err := t.queries.AbandonSMS(ctx, t.on(tx), dbsqlc.AbandonSMSParams{RunID: r, Error: &gaveUp, Now: t.clock(), LookupAfter: t.lookupAfter[0]})
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
			outcome := SettledText{ID: TextID(row.ID), Tenant: Tenant(row.Tenant), Recipient: row.Recipient, Err: errQueueGaveUpOnText}
			if row.State == dbsqlc.SmsStateUnknown {
				outcome.State = TextUnknown
				if t.hooks.OnTextUnknown != nil {
					return t.hooks.OnTextUnknown(ctx, tx, outcome)
				}
				return nil
			}
			outcome.State, outcome.Failure = TextFailed, TextFailureAbandoned
			if t.hooks.OnTextFailed != nil {
				return t.hooks.OnTextFailed(ctx, tx, outcome)
			}
			return nil
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("herald: abandoning text run %v: %w", RunID(r), err))
		}
	}
	return errors.Join(errs...)
}

// Text is a stored text and what came of it.
type Text struct {
	ID        TextID
	Tenant    Tenant
	Recipient string
	State     TextState
	// Failure says why a failed text failed; "" otherwise.
	Failure TextFailure
	// Undelivered says why an undelivered text wasn't; "" otherwise.
	Undelivered sms.EventKind
	// Attempts counts the sends the provider answered about.
	Attempts      int
	NextAttemptAt time.Time
	// NotAfter is when it stops being worth sending; zero for never.
	NotAfter time.Time
	// Sending says a send is under way, or, for an unknown text, was made and its answer lost.
	Sending bool
	// ProviderID is the provider's id of an accepted text, such as Twilio's SID.
	ProviderID string
	// Status and Code are the last send's answer: see sms.Result.
	Status, Code int
	// Error is the last send's error, if it failed.
	Error      string
	CreatedAt  time.Time
	UpdatedAt  time.Time
	AcceptedAt time.Time
}

// GetText returns the tenant's text, or ErrNotFound.
func (t *Texter) GetText(ctx context.Context, tenant Tenant, id TextID) (Text, error) {
	row, err := t.queries.GetSMS(ctx, t.conn(), dbsqlc.GetSMSParams{Tenant: string(tenant), ID: uuid.UUID(id)})
	if errors.Is(err, pgx.ErrNoRows) {
		return Text{}, ErrNotFound
	}
	if err != nil {
		return Text{}, err
	}
	x := Text{
		ID: TextID(row.ID), Tenant: Tenant(row.Tenant), Recipient: row.Recipient, State: TextState(row.State),
		Attempts: int(row.Attempts), NextAttemptAt: row.NextAttemptAt, Sending: row.SendingAt != nil,
		CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}
	if row.Failure != nil {
		x.Failure = TextFailure(*row.Failure)
	}
	if row.Undelivered != nil {
		x.Undelivered = sms.EventKind(*row.Undelivered)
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
