package herald

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/mail"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/engine"
)

// SendOptions are a Send's choices.
type SendOptions struct {
	// NotAfter, if set, is when the email stops being worth sending, as for a code that
	// expires: one not sent by then, as while the relay is held, fails as expired.
	NotAfter time.Time
}

// errLost is the error of an email whose send was marked and whose answer never came.
var errLost = errors.New("herald: the email was sent and its answer was lost")

// errQueueGaveUpOnEmail is the error of an email its queue gave up on.
var errQueueGaveUpOnEmail = errors.New("herald: the queue gave up on the email")

// Send stores the email for its one recipient, msg.To, and queues it to be sent, in the
// Mailer's transaction when it is bound to one by With. Its Message-ID is the EmailID,
// whatever msg.ID says. An error wrapping email.ErrMessage is a message that can't be sent
// as it is, and ErrInvalidTenant a tenant that isn't one.
func (m *Mailer) Send(ctx context.Context, tenant Tenant, msg email.Message, opts SendOptions) (EmailID, error) {
	if !tenant.valid() {
		return EmailID{}, ErrInvalidTenant
	}
	id := uuid.NewV7()
	msg.ID = id.String()
	if err := msg.Validate(); err != nil {
		return EmailID{}, err
	}
	to, err := mail.ParseAddress(msg.To)
	if err != nil {
		return EmailID{}, fmt.Errorf("%w: To: %w", email.ErrMessage, err)
	}
	headers, err := json.Marshal(msg.Header)
	if err != nil {
		return EmailID{}, err
	}
	var notAfter *time.Time
	if !opts.NotAfter.IsZero() {
		notAfter = &opts.NotAfter
	}
	run := uuid.NewV7()
	err = m.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := m.queries.InsertEmail(ctx, m.on(tx), dbsqlc.InsertEmailParams{
			ID: id, Tenant: string(tenant), Recipient: address(to.Address),
			FromAddress: msg.From, ToAddress: msg.To, ReplyTo: msg.ReplyTo, Subject: msg.Subject,
			TextBody: msg.Text, HtmlBody: msg.HTML, Headers: headers, Unsubscribe: msg.Unsubscribe,
			RunID: run, NotAfter: notAfter, Now: m.clock(),
		}); err != nil {
			return err
		}
		return m.queue.Enqueue(ctx, tx, []Run{{ID: RunID(run)}})
	})
	if err != nil {
		return EmailID{}, err
	}
	return EmailID(id), nil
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
func (m *Mailer) Attempt(ctx context.Context, run RunID) (Next, error) {
	next, err := engine.New(mailSends{m}, engine.Config{
		InTx: m.inTx, SendLimit: m.sendLimit, Grace: m.grace,
		LostAfter: m.sendLimit + max(m.grace, 0) + sendSlack,
		Retry:     m.retry, Record: outlive, RecordTries: recordTries,
	}).Attempt(ctx, uuid.UUID(run))
	return nextOf(next), err
}

func nextOf(n engine.Next) Next {
	switch n.Kind {
	case engine.Done:
		return Next{Kind: NextDone, After: n.After, Err: n.Err}
	case engine.RetryLater:
		return Next{Kind: NextRetry, After: n.After, Err: n.Err}
	case engine.Wait:
		return Next{Kind: NextWait, After: n.After, Err: n.Err}
	}
	return Next{}
}

// mailSends is the Mailer's emails, to the send engine.
type mailSends struct{ m *Mailer }

var _ engine.Channel[dbsqlc.LockEmailToSendRow, SettledEmail, email.Result] = mailSends{}

func (s mailSends) LockToSend(ctx context.Context, tx pgx.Tx, run uuid.UUID) (engine.Pending[dbsqlc.LockEmailToSendRow, SettledEmail], bool, error) {
	m := s.m
	row, err := m.queries.LockEmailToSend(ctx, m.on(tx), dbsqlc.LockEmailToSendParams{RunID: run, Now: m.clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return engine.Pending[dbsqlc.LockEmailToSendRow, SettledEmail]{}, false, nil
	}
	if err != nil {
		return engine.Pending[dbsqlc.LockEmailToSendRow, SettledEmail]{}, false, err
	}
	return engine.Pending[dbsqlc.LockEmailToSendRow, SettledEmail]{
		ID: row.ID, Attempts: row.Attempts, SendingAt: row.SendingAt, Answer: row.Answer,
		NotAfter: row.NotAfter, Suppressed: row.Suppressed, NextAttemptAt: row.NextAttemptAt,
		HeldUntil: row.HeldUntil, Now: row.Now, Message: row,
		Of: SettledEmail{ID: EmailID(row.ID), Tenant: Tenant(row.Tenant), Recipient: row.Recipient},
	}, true, nil
}

func (s mailSends) MarkSending(ctx context.Context, tx pgx.Tx, id uuid.UUID, now time.Time) error {
	return s.m.queries.MarkEmailSending(ctx, s.m.on(tx), dbsqlc.MarkEmailSendingParams{ID: id, Now: &now})
}

func (s mailSends) Send(ctx context.Context, row dbsqlc.LockEmailToSendRow) email.Result {
	msg := email.Message{
		ID: row.ID.String(), From: row.FromAddress, To: row.ToAddress, ReplyTo: row.ReplyTo,
		Subject: row.Subject, Text: row.TextBody, HTML: row.HtmlBody, Unsubscribe: row.Unsubscribe,
	}
	if err := json.Unmarshal(row.Headers, &msg.Header); err != nil {
		return email.Result{Outcome: email.Invalid, Err: fmt.Errorf("herald: reading the email's headers: %w", err)}
	}
	return s.m.sender.Send(ctx, msg)
}

func (mailSends) Cancelled(ctx context.Context) email.Result {
	return email.Result{Outcome: email.Cancelled, Err: context.Cause(ctx)}
}

// Verdict reads the relay's answer: a relay that couldn't be reached, secured or logged in
// to is held, whatever the answer was.
func (mailSends) Verdict(res email.Result) engine.Verdict {
	switch {
	case res.Outcome == email.Accepted:
		return engine.Accepted
	case res.Outcome == email.Cancelled:
		return engine.Cancelled
	case res.Outcome == email.Invalid:
		return engine.Invalid
	case res.Step.Relay():
		return engine.Hold
	case res.Outcome == email.Deferred:
		return engine.Retry
	case res.Outcome == email.Rejected, res.Outcome == email.Refused:
		return engine.Failed
	}
	return engine.Unknown
}

func (mailSends) Lost() email.Result { return email.Result{Err: errLost} }

func (mailSends) Err(res email.Result) error { return res.Err }

func (s mailSends) LockSent(ctx context.Context, tx pgx.Tx, id uuid.UUID, sendingAt time.Time) (engine.Sent[SettledEmail], bool, error) {
	m := s.m
	row, err := m.queries.LockEmailSent(ctx, m.on(tx), dbsqlc.LockEmailSentParams{ID: id, SendingAt: &sendingAt, Now: m.clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return engine.Sent[SettledEmail]{}, false, nil
	}
	if err != nil {
		return engine.Sent[SettledEmail]{}, false, err
	}
	return engine.Sent[SettledEmail]{
		ID: row.ID, Attempts: row.Attempts, Unknown: row.State == dbsqlc.EmailStateUnknown, Now: row.Now,
		Of: SettledEmail{ID: EmailID(row.ID), Tenant: Tenant(row.Tenant), Recipient: row.Recipient},
	}, true, nil
}

func (s mailSends) KeepAnswer(ctx context.Context, id uuid.UUID, sendingAt time.Time, res email.Result) {
	m := s.m
	answer, err := json.Marshal(answerOf(res))
	if err == nil {
		err = m.queries.StoreEmailAnswer(ctx, m.conn(), dbsqlc.StoreEmailAnswerParams{ID: id, SendingAt: &sendingAt, Answer: answer})
	}
	if err != nil {
		m.logger.ErrorContext(ctx, "herald: an email's answer couldn't be kept, and the send will be taken for lost", "email", EmailID(id), "error", err)
	}
}

func (mailSends) ReadAnswer(answer []byte) (email.Result, error) { return answerFrom(answer) }

func (s mailSends) Accept(ctx context.Context, tx pgx.Tx, sent engine.Sent[SettledEmail], attempts int32, res email.Result) error {
	m := s.m
	q := m.on(tx)
	if err := m.settleEmail(ctx, q, settleParams(sent.ID, dbsqlc.EmailStateAccepted, nil, attempts, sent.Now, res)); err != nil {
		return err
	}
	ended, err := m.queries.RelayAccepted(ctx, q)
	if err != nil {
		return err
	}
	if len(ended) == 0 || m.hooks.OnRelayRecovered == nil {
		return nil
	}
	spell := ended[0]
	r := Relay{Holds: int(spell.Holds), Err: spell.LastError}
	if spell.HeldUntil != nil {
		r.HeldUntil = *spell.HeldUntil
	}
	if spell.HeldSince != nil {
		r.HeldSince = *spell.HeldSince
	}
	return m.hooks.OnRelayRecovered(ctx, tx, r)
}

func (s mailSends) Requeue(ctx context.Context, tx pgx.Tx, sent engine.Sent[SettledEmail], attempts int32, at time.Time, res email.Result) error {
	p := settleParams(sent.ID, dbsqlc.EmailStateQueued, nil, attempts, sent.Now, res)
	p.NextAttemptAt = at
	return s.m.settleEmail(ctx, s.m.on(tx), p)
}

func (s mailSends) Clear(ctx context.Context, tx pgx.Tx, id uuid.UUID, now, at time.Time, res email.Result) error {
	p := settleParams(id, dbsqlc.EmailStateQueued, nil, 0, now, res)
	return s.m.queries.ClearEmailSending(ctx, s.m.on(tx), dbsqlc.ClearEmailSendingParams{
		ID: id, NextAttemptAt: at, Code: p.Code, Status: p.Status, Step: p.Step, Error: p.Error, Now: now,
	})
}

// HoldProvider holds the relay after a send it couldn't be reached, secured or logged in
// for: the email is sent again once the hold is over, counting nothing.
func (s mailSends) HoldProvider(ctx context.Context, tx pgx.Tx, id uuid.UUID, now time.Time, res email.Result) (time.Time, error) {
	m := s.m
	h, err := m.queries.HoldRelay(ctx, m.on(tx), dbsqlc.HoldRelayParams{Now: now, Base: relayHold, Most: maxHold, LastError: errText(res.Err)})
	if err != nil {
		return time.Time{}, err
	}
	if err := s.Clear(ctx, tx, id, now, h.HeldUntil, res); err != nil {
		return time.Time{}, err
	}
	if h.Began && m.hooks.OnRelayHeld != nil {
		if err := m.hooks.OnRelayHeld(ctx, tx, Relay{HeldUntil: h.HeldUntil, HeldSince: now, Holds: 1, Err: errText(res.Err)}); err != nil {
			return time.Time{}, err
		}
	}
	return h.HeldUntil, nil
}

func (s mailSends) Fail(ctx context.Context, tx pgx.Tx, outcome SettledEmail, id uuid.UUID, attempts int32, now time.Time, why engine.Why, res *email.Result) (runErr, err error) {
	m := s.m
	var r email.Result
	if res != nil {
		r = *res
		outcome.Err = r.Err
	}
	var f EmailFailure
	switch why {
	case engine.Expired:
		f = EmailFailureExpired
	case engine.Suppressed:
		f = EmailFailureSuppressed
	case engine.BadMessage:
		f = EmailFailureInvalid
	case engine.Exhausted:
		f = EmailFailureExhausted
	case engine.Refused:
		f = EmailFailureRefused
		if r.Outcome == email.Rejected {
			f = EmailFailureRejected
			if r.Status.Cause() == email.CauseAddress {
				if _, err := m.queries.SuppressEmailAddress(ctx, m.on(tx), dbsqlc.SuppressEmailAddressParams{
					Address: outcome.Recipient, Reason: dbsqlc.EmailSuppressionReasonRejected, EmailID: &id,
					Detail: errText(r.Err), Now: &now,
				}); err != nil {
					return nil, err
				}
			}
		}
	}
	failure := dbsqlc.EmailFailure(f)
	if err := m.settleEmail(ctx, m.on(tx), settleParams(id, dbsqlc.EmailStateFailed, &failure, attempts, now, r)); err != nil {
		return nil, err
	}
	outcome.State, outcome.Failure = EmailFailed, f
	if m.hooks.OnEmailFailed != nil {
		if err := m.hooks.OnEmailFailed(ctx, tx, outcome); err != nil {
			return nil, err
		}
	}
	return fmt.Errorf("herald: the email failed as %s: %w", f, cmpErr(r.Err, errors.New(string(f)))), nil
}

func (s mailSends) SettleUnknown(ctx context.Context, tx pgx.Tx, outcome SettledEmail, id uuid.UUID, attempts int32, now time.Time, res email.Result) error {
	m := s.m
	if err := m.settleEmail(ctx, m.on(tx), settleParams(id, dbsqlc.EmailStateUnknown, nil, attempts, now, res)); err != nil {
		return err
	}
	if m.hooks.OnEmailUnknown == nil {
		return nil
	}
	outcome.State, outcome.Err = EmailUnknown, res.Err
	return m.hooks.OnEmailUnknown(ctx, tx, outcome)
}

func settleParams(id uuid.UUID, state dbsqlc.EmailState, failure *dbsqlc.EmailFailure, attempts int32, now time.Time, res email.Result) dbsqlc.SettleEmailParams {
	p := dbsqlc.SettleEmailParams{ID: id, State: state, Failure: failure, Attempts: attempts, NextAttemptAt: now, Now: now}
	if res.Code != 0 {
		code := int32(res.Code) //nolint:gosec // an SMTP reply code
		p.Code = &code
	}
	if res.Status != (email.Status{}) {
		s := res.Status.String()
		p.Status = &s
	}
	if res.Step != email.StepNone {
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

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func cmpErr(err, fallback error) error {
	if err != nil {
		return err
	}
	return fallback
}

// Abandon settles the runs' emails, those still queued on those runs: their queue gave up
// on them. One whose send was marked becomes unknown, as it may have been accepted; the
// rest fail as abandoned. Calling it again is harmless.
func (m *Mailer) Abandon(ctx context.Context, runs ...RunID) error {
	if len(runs) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, len(runs))
	for i, r := range runs {
		ids[i] = uuid.UUID(r)
	}
	queued, err := m.queries.QueuedEmailRuns(ctx, m.conn(), ids)
	if err != nil {
		return err
	}
	var errs []error
	for _, r := range queued {
		err := m.inTx(ctx, func(tx pgx.Tx) error {
			gaveUp := errQueueGaveUpOnEmail.Error()
			row, err := m.queries.AbandonEmail(ctx, m.on(tx), dbsqlc.AbandonEmailParams{RunID: r, Error: &gaveUp, Now: m.clock(), LookupAfter: m.lookupAfter[0]})
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
			outcome := SettledEmail{ID: EmailID(row.ID), Tenant: Tenant(row.Tenant), Recipient: row.Recipient, Err: errQueueGaveUpOnEmail}
			if row.State == dbsqlc.EmailStateUnknown {
				outcome.State = EmailUnknown
				if m.hooks.OnEmailUnknown != nil {
					return m.hooks.OnEmailUnknown(ctx, tx, outcome)
				}
				return nil
			}
			outcome.State, outcome.Failure = EmailFailed, EmailFailureAbandoned
			if m.hooks.OnEmailFailed != nil {
				return m.hooks.OnEmailFailed(ctx, tx, outcome)
			}
			return nil
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("herald: abandoning email run %v: %w", RunID(r), err))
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

func answerOf(r email.Result) storedAnswer {
	a := storedAnswer{Outcome: int(r.Outcome), Code: r.Code, Step: int(r.Step), Response: r.Response, Err: errText(r.Err)}
	if r.Status != (email.Status{}) {
		a.Status = r.Status.String()
	}
	return a
}

func answerFrom(b []byte) (email.Result, error) {
	var a storedAnswer
	if err := json.Unmarshal(b, &a); err != nil {
		return email.Result{}, fmt.Errorf("herald: reading a kept answer: %w", err)
	}
	r := email.Result{Outcome: email.Outcome(a.Outcome), Code: a.Code, Step: email.Step(a.Step), Response: a.Response}
	r.Status, _ = email.ParseStatus(a.Status)
	if a.Err != "" {
		r.Err = errors.New(a.Err)
	}
	return r, nil
}
