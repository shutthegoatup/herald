package email

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/mail"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/engine"
	"github.com/shutthegoatup/herald/internal/store"
)

// SendOptions are a Send's choices.
type SendOptions struct {
	// NotAfter, if set, is when the email stops being worth sending, as for a code that
	// expires: one not sent by then, as while the relay is held, fails as expired.
	NotAfter time.Time
}

// errLost is the error of an email whose send was marked and whose answer never came.
var errLost = errors.New("herald: the email was sent and its answer was lost")

// errQueueGaveUp is the error of an email its queue gave up on.
var errQueueGaveUp = errors.New("herald: the queue gave up on the email")

// Send stores the email for its one recipient, msg.To, and queues it to be sent, in the
// Mailer's transaction when it is bound to one by With. Its Message-ID is the ID,
// whatever msg.ID says. An error wrapping ErrMessage is a message that can't be sent
// as it is, and ErrInvalidTenant a tenant that isn't one.
func (m *Mailer) Send(ctx context.Context, tenant herald.Tenant, msg Message, opts SendOptions) (ID, error) {
	if !store.ValidTenant(tenant) {
		return ID{}, herald.ErrInvalidTenant
	}
	id := uuid.NewV7()
	msg.ID = id.String()
	if err := msg.Validate(); err != nil {
		return ID{}, err
	}
	to, err := mail.ParseAddress(msg.To)
	if err != nil {
		return ID{}, fmt.Errorf("%w: To: %w", ErrMessage, err)
	}
	headers, err := json.Marshal(msg.Header)
	if err != nil {
		return ID{}, err
	}
	var notAfter *time.Time
	if !opts.NotAfter.IsZero() {
		notAfter = &opts.NotAfter
	}
	run := uuid.NewV7()
	err = m.db.InTx(ctx, func(tx pgx.Tx) error {
		if _, err := m.queries.InsertEmail(ctx, m.db.On(tx), dbsqlc.InsertEmailParams{
			ID: id, Tenant: string(tenant), Recipient: address(to.Address),
			FromAddress: msg.From, ToAddress: msg.To, ReplyTo: msg.ReplyTo, Subject: msg.Subject,
			TextBody: msg.Text, HtmlBody: msg.HTML, Headers: headers, Unsubscribe: msg.Unsubscribe,
			RunID: run, NotAfter: notAfter, Now: m.db.Clock(),
		}); err != nil {
			return err
		}
		return m.queue.Enqueue(ctx, tx, []herald.Run{{ID: herald.RunID(run)}})
	})
	if err != nil {
		return ID{}, err
	}
	return ID(id), nil
}

// address is how suppression keys an address. The local part is case-sensitive by RFC 5321
// §2.4, but no relay herald sends through treats it so, and a bounce's address may differ
// in case from the one sent to.
func address(a string) string { return strings.ToLower(a) }

// Attempt makes the run's send, if its email is due, its recipient isn't suppressed and the
// relay isn't held, and records what came of it. It marks the send, and commits the mark,
// before the relay is asked: a run that finds a mark with no outcome never sends again, so
// an email is sent at most once whatever crashes. An error is herald's own: see FaultWait.
//
// When ctx ends during a send, the send has MailerConfig.ShutdownGrace to finish; a send
// that hasn't begun doesn't, and the run waits to be made again. The outcome is recorded
// whether or not ctx has ended. Call it on a Mailer on herald's pool, not one bound to a
// transaction by With: the mark must commit before the send.
func (m *Mailer) Attempt(ctx context.Context, run herald.RunID) (herald.Next, error) {
	return engine.New(mailSends{m}, engine.Config{
		InTx: m.db.InTx, SendLimit: m.sendLimit, Grace: m.grace,
		LostAfter: m.sendLimit + max(m.grace, 0) + engine.SendSlack,
		Retry:     m.retry, Record: store.Outlive, RecordTries: store.RecordTries,
	}).Attempt(ctx, uuid.UUID(run))
}

// mailSends is the Mailer's emails, to the send engine.
type mailSends struct{ m *Mailer }

var _ engine.Channel[dbsqlc.LockEmailToSendRow, SettledMessage, Result] = mailSends{}

func (s mailSends) LockToSend(ctx context.Context, tx pgx.Tx, run uuid.UUID) (engine.Pending[dbsqlc.LockEmailToSendRow, SettledMessage], bool, error) {
	m := s.m
	row, err := m.queries.LockEmailToSend(ctx, m.db.On(tx), dbsqlc.LockEmailToSendParams{RunID: run, Now: m.db.Clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return engine.Pending[dbsqlc.LockEmailToSendRow, SettledMessage]{}, false, nil
	}
	if err != nil {
		return engine.Pending[dbsqlc.LockEmailToSendRow, SettledMessage]{}, false, err
	}
	return engine.Pending[dbsqlc.LockEmailToSendRow, SettledMessage]{
		ID: row.ID, Attempts: row.Attempts, SendingAt: row.SendingAt, Answer: row.Answer,
		NotAfter: row.NotAfter, Suppressed: row.Suppressed, NextAttemptAt: row.NextAttemptAt,
		HeldUntil: row.HeldUntil, Now: row.Now, Message: row,
		Of: SettledMessage{ID: ID(row.ID), Tenant: herald.Tenant(row.Tenant), Recipient: row.Recipient},
	}, true, nil
}

func (s mailSends) MarkSending(ctx context.Context, tx pgx.Tx, id uuid.UUID, now time.Time) error {
	return s.m.queries.MarkEmailSending(ctx, s.m.db.On(tx), dbsqlc.MarkEmailSendingParams{ID: id, Now: &now})
}

func (s mailSends) Send(ctx context.Context, row dbsqlc.LockEmailToSendRow) Result {
	msg := Message{
		ID: row.ID.String(), From: row.FromAddress, To: row.ToAddress, ReplyTo: row.ReplyTo,
		Subject: row.Subject, Text: row.TextBody, HTML: row.HtmlBody, Unsubscribe: row.Unsubscribe,
	}
	if err := json.Unmarshal(row.Headers, &msg.Header); err != nil {
		return Result{Outcome: Invalid, Err: fmt.Errorf("herald: reading the email's headers: %w", err)}
	}
	return s.m.sender.Send(ctx, msg)
}

func (mailSends) Cancelled(ctx context.Context) Result {
	return Result{Outcome: Cancelled, Err: context.Cause(ctx)}
}

// Verdict reads the relay's answer: a relay that couldn't be reached, secured or logged in
// to is held, whatever the answer was.
func (mailSends) Verdict(res Result) engine.Verdict {
	switch {
	case res.Outcome == Accepted:
		return engine.Accepted
	case res.Outcome == Cancelled:
		return engine.Cancelled
	case res.Outcome == Invalid:
		return engine.Invalid
	case res.Step.Relay():
		return engine.Hold
	case res.Outcome == Deferred:
		return engine.Retry
	case res.Outcome == Rejected, res.Outcome == Refused:
		return engine.Failed
	}
	return engine.Unknown
}

func (mailSends) Lost() Result { return Result{Err: errLost} }

func (mailSends) Err(res Result) error { return res.Err }

func (s mailSends) LockSent(ctx context.Context, tx pgx.Tx, id uuid.UUID, sendingAt time.Time) (engine.Sent[SettledMessage], bool, error) {
	m := s.m
	row, err := m.queries.LockEmailSent(ctx, m.db.On(tx), dbsqlc.LockEmailSentParams{ID: id, SendingAt: &sendingAt, Now: m.db.Clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return engine.Sent[SettledMessage]{}, false, nil
	}
	if err != nil {
		return engine.Sent[SettledMessage]{}, false, err
	}
	return engine.Sent[SettledMessage]{
		ID: row.ID, Attempts: row.Attempts, Unknown: row.State == dbsqlc.EmailStateUnknown, Now: row.Now,
		Of: SettledMessage{ID: ID(row.ID), Tenant: herald.Tenant(row.Tenant), Recipient: row.Recipient},
	}, true, nil
}

func (s mailSends) KeepAnswer(ctx context.Context, id uuid.UUID, sendingAt time.Time, res Result) {
	m := s.m
	answer, err := json.Marshal(answerOf(res))
	if err == nil {
		err = m.queries.StoreEmailAnswer(ctx, m.db.Conn(), dbsqlc.StoreEmailAnswerParams{ID: id, SendingAt: &sendingAt, Answer: answer})
	}
	if err != nil {
		m.logger.ErrorContext(ctx, "herald: an email's answer couldn't be kept, and the send will be taken for lost", "email", ID(id), "error", err)
	}
}

func (mailSends) ReadAnswer(answer []byte) (Result, error) { return answerFrom(answer) }

func (s mailSends) Accept(ctx context.Context, tx pgx.Tx, sent engine.Sent[SettledMessage], attempts int32, res Result) error {
	m := s.m
	q := m.db.On(tx)
	if err := m.settleEmail(ctx, q, settleParams(sent.ID, dbsqlc.EmailStateAccepted, nil, attempts, sent.Now, res)); err != nil {
		return err
	}
	ended, err := m.queries.RelayAccepted(ctx, q)
	if err != nil {
		return err
	}
	if len(ended) == 0 || m.hooks.OnProviderRecovered == nil {
		return nil
	}
	spell := ended[0]
	r := Hold{Holds: int(spell.Holds), Err: spell.LastError}
	if spell.HeldUntil != nil {
		r.HeldUntil = *spell.HeldUntil
	}
	if spell.HeldSince != nil {
		r.HeldSince = *spell.HeldSince
	}
	return m.hooks.OnProviderRecovered(ctx, tx, r)
}

func (s mailSends) Requeue(ctx context.Context, tx pgx.Tx, sent engine.Sent[SettledMessage], attempts int32, at time.Time, res Result) error {
	p := settleParams(sent.ID, dbsqlc.EmailStateQueued, nil, attempts, sent.Now, res)
	p.NextAttemptAt = at
	return s.m.settleEmail(ctx, s.m.db.On(tx), p)
}

func (s mailSends) Clear(ctx context.Context, tx pgx.Tx, id uuid.UUID, now, at time.Time, res Result) error {
	p := settleParams(id, dbsqlc.EmailStateQueued, nil, 0, now, res)
	return s.m.queries.ClearEmailSending(ctx, s.m.db.On(tx), dbsqlc.ClearEmailSendingParams{
		ID: id, NextAttemptAt: at, Code: p.Code, Status: p.Status, Step: p.Step, Error: p.Error, Now: now,
	})
}

// HoldProvider holds the relay after a send it couldn't be reached, secured or logged in
// for: the email is sent again once the hold is over, counting nothing.
func (s mailSends) HoldProvider(ctx context.Context, tx pgx.Tx, id uuid.UUID, now time.Time, res Result) (time.Time, error) {
	m := s.m
	h, err := m.queries.HoldRelay(ctx, m.db.On(tx), dbsqlc.HoldRelayParams{Now: now, Base: engine.HoldBase, Most: engine.MaxHold, LastError: store.ErrorText(res.Err)})
	if err != nil {
		return time.Time{}, err
	}
	if err := s.Clear(ctx, tx, id, now, h.HeldUntil, res); err != nil {
		return time.Time{}, err
	}
	if h.Began && m.hooks.OnProviderHeld != nil {
		if err := m.hooks.OnProviderHeld(ctx, tx, Hold{HeldUntil: h.HeldUntil, HeldSince: now, Holds: 1, Err: store.ErrorText(res.Err)}); err != nil {
			return time.Time{}, err
		}
	}
	return h.HeldUntil, nil
}

func (s mailSends) Fail(ctx context.Context, tx pgx.Tx, outcome SettledMessage, id uuid.UUID, attempts int32, now time.Time, why engine.Why, res *Result) (runErr, err error) {
	m := s.m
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
			if r.Status.Cause() == CauseAddress {
				if _, err := m.queries.SuppressEmailAddress(ctx, m.db.On(tx), dbsqlc.SuppressEmailAddressParams{
					Address: outcome.Recipient, Reason: dbsqlc.EmailSuppressionReasonRejected, EmailID: &id,
					Detail: store.ErrorText(r.Err), Now: &now,
				}); err != nil {
					return nil, err
				}
			}
		}
	}
	failure := dbsqlc.EmailFailure(f)
	if err := m.settleEmail(ctx, m.db.On(tx), settleParams(id, dbsqlc.EmailStateFailed, &failure, attempts, now, r)); err != nil {
		return nil, err
	}
	outcome.State, outcome.Failure = StateFailed, f
	if m.hooks.OnFailed != nil {
		if err := m.hooks.OnFailed(ctx, tx, outcome); err != nil {
			return nil, err
		}
	}
	return fmt.Errorf("herald: the email failed as %s: %w", f, cmp.Or(r.Err, errors.New(string(f)))), nil
}

func (s mailSends) SettleUnknown(ctx context.Context, tx pgx.Tx, outcome SettledMessage, id uuid.UUID, attempts int32, now time.Time, res Result) error {
	m := s.m
	if err := m.settleEmail(ctx, m.db.On(tx), settleParams(id, dbsqlc.EmailStateUnknown, nil, attempts, now, res)); err != nil {
		return err
	}
	if m.hooks.OnUnknown == nil {
		return nil
	}
	outcome.State, outcome.Err = StateUnknown, res.Err
	return m.hooks.OnUnknown(ctx, tx, outcome)
}

func settleParams(id uuid.UUID, state dbsqlc.EmailState, failure *dbsqlc.EmailFailure, attempts int32, now time.Time, res Result) dbsqlc.SettleEmailParams {
	p := dbsqlc.SettleEmailParams{ID: id, State: state, Failure: failure, Attempts: attempts, NextAttemptAt: now, Now: now}
	if res.Code != 0 {
		code := int32(res.Code) //nolint:gosec // an SMTP reply code
		p.Code = &code
	}
	if res.Status != (Status{}) {
		s := res.Status.String()
		p.Status = &s
	}
	if res.Step != StepNone {
		s := res.Step.String()
		p.Step = &s
	}
	if res.Response != "" {
		p.Response = &res.Response
	}
	if res.Err != nil {
		s := res.Err.Error()
		p.Error = &s
	}
	return p
}

// Abandon settles the runs' emails, those still queued on those runs: their queue gave up
// on them. One whose send was marked becomes unknown, as it may have been accepted; the
// rest fail as abandoned. Calling it again is harmless.
func (m *Mailer) Abandon(ctx context.Context, runs ...herald.RunID) error {
	if len(runs) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, len(runs))
	for i, r := range runs {
		ids[i] = uuid.UUID(r)
	}
	queued, err := m.queries.QueuedEmailRuns(ctx, m.db.Conn(), ids)
	if err != nil {
		return err
	}
	var errs []error
	for _, r := range queued {
		err := m.db.InTx(ctx, func(tx pgx.Tx) error {
			gaveUp := errQueueGaveUp.Error()
			row, err := m.queries.AbandonEmail(ctx, m.db.On(tx), dbsqlc.AbandonEmailParams{RunID: r, Error: &gaveUp, Now: m.db.Clock(), LookupAfter: m.lookupAfter[0]})
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
			outcome := SettledMessage{ID: ID(row.ID), Tenant: herald.Tenant(row.Tenant), Recipient: row.Recipient, Err: errQueueGaveUp}
			if row.State == dbsqlc.EmailStateUnknown {
				outcome.State = StateUnknown
				if m.hooks.OnUnknown != nil {
					return m.hooks.OnUnknown(ctx, tx, outcome)
				}
				return nil
			}
			outcome.State, outcome.Failure = StateFailed, FailureAbandoned
			if m.hooks.OnFailed != nil {
				return m.hooks.OnFailed(ctx, tx, outcome)
			}
			return nil
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("herald: abandoning email run %v: %w", herald.RunID(r), err))
		}
	}
	return errors.Join(errs...)
}

// storedAnswer is a send's answer as the email keeps it until it is recorded: the outcome
// and step by number, as every version has stored them.
type storedAnswer struct {
	Outcome  int    `json:"outcome"`
	Code     int    `json:"code,omitzero"`
	Status   string `json:"status,omitzero"`
	Step     int    `json:"step,omitzero"`
	Response string `json:"response,omitzero"`
	Err      string `json:"error,omitzero"`
}

func answerOf(r Result) storedAnswer {
	a := storedAnswer{Outcome: int(r.Outcome), Code: r.Code, Step: int(r.Step), Response: r.Response, Err: store.ErrorText(r.Err)}
	if r.Status != (Status{}) {
		a.Status = r.Status.String()
	}
	return a
}

func answerFrom(b []byte) (Result, error) {
	var a storedAnswer
	if err := json.Unmarshal(b, &a); err != nil {
		return Result{}, fmt.Errorf("herald: reading a kept answer: %w", err)
	}
	r := Result{Outcome: Outcome(a.Outcome), Code: a.Code, Step: Step(a.Step), Response: a.Response}
	r.Status, _ = ParseStatus(a.Status)
	if a.Err != "" {
		r.Err = errors.New(a.Err)
	}
	return r, nil
}
