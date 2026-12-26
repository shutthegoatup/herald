package herald

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/mail"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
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
	if ctx.Err() != nil {
		return Next{Kind: NextWait}, nil
	}
	var (
		next = Next{Kind: NextDone}
		send *dbsqlc.LockEmailToSendRow
	)
	// The mark commits whether or not ctx ends meanwhile: a mark cancelled half-way could be
	// left committed with no send behind it, and taken for a send that was lost.
	markCtx, cancelMark := outlive(ctx)
	defer cancelMark()
	err := m.inTx(markCtx, func(tx pgx.Tx) error {
		row, err := m.queries.LockEmailToSend(markCtx, m.on(tx), dbsqlc.LockEmailToSendParams{RunID: uuid.UUID(run), Now: m.clock()})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		next, send, err = m.prepare(markCtx, tx, row)
		return err
	})
	if err != nil || send == nil {
		return next, err
	}
	res := m.sendOnce(ctx, *send)
	ctx, cancel := outlive(ctx)
	defer cancel()
	return m.settle(ctx, *send, res)
}

// prepare decides, holding the email, whether it is sent now: if it is, it marks the send.
func (m *Mailer) prepare(ctx context.Context, tx pgx.Tx, row dbsqlc.LockEmailToSendRow) (Next, *dbsqlc.LockEmailToSendRow, error) {
	now := row.Now
	q := m.on(tx)
	outcome := SettledEmail{ID: EmailID(row.ID), Tenant: Tenant(row.Tenant), Recipient: row.Recipient}
	switch {
	case row.SendingAt != nil && row.Answer != nil:
		res, err := answerFrom(row.Answer)
		if err != nil {
			return Next{}, nil, err
		}
		next, err := m.record(ctx, tx, dbsqlc.LockEmailSentRow{
			ID: row.ID, Tenant: row.Tenant, Recipient: row.Recipient, Attempts: row.Attempts,
			State: dbsqlc.EmailStateQueued, Now: now,
		}, res)
		return next, nil, err
	case row.SendingAt != nil:
		lostAfter := m.sendLimit + max(m.grace, 0) + sendSlack
		if since := now.Sub(*row.SendingAt); since < lostAfter {
			return Next{Kind: NextWait, After: lostAfter - since}, nil, nil
		}
		return Next{Kind: NextDone}, nil, m.unknown(ctx, tx, row.ID, row.Attempts, now, outcome, errLost)
	case row.NotAfter != nil && !now.Before(*row.NotAfter):
		return m.fail(ctx, tx, row.ID, row.Attempts, now, outcome, EmailFailureExpired, nil)
	case row.Suppressed:
		return m.fail(ctx, tx, row.ID, row.Attempts, now, outcome, EmailFailureSuppressed, nil)
	case now.Before(row.NextAttemptAt):
		return Next{Kind: NextWait, After: until(row.NextAttemptAt.Sub(now), now, row.NotAfter)}, nil, nil
	case row.HeldUntil != nil && now.Before(*row.HeldUntil):
		held := row.HeldUntil.Sub(now)
		// Spread over as long again, so a backlog doesn't come back at once.
		return Next{Kind: NextWait, After: until(held+rand.N(held), now, row.NotAfter)}, nil, nil
	}
	if err := m.queries.MarkEmailSending(ctx, q, dbsqlc.MarkEmailSendingParams{ID: row.ID, Now: &now}); err != nil {
		return Next{}, nil, err
	}
	row.SendingAt = &now
	return Next{}, &row, nil
}

// until is wait, or less if the email expires sooner, so it fails as expired on time.
func until(wait time.Duration, now time.Time, notAfter *time.Time) time.Duration {
	if notAfter == nil {
		return wait
	}
	return min(wait, notAfter.Sub(now))
}

// sendOnce sends the email. Its context ends ShutdownGrace after ctx does, or at SendLimit.
func (m *Mailer) sendOnce(ctx context.Context, row dbsqlc.LockEmailToSendRow) email.Result {
	msg := email.Message{
		ID: row.ID.String(), From: row.FromAddress, To: row.ToAddress, ReplyTo: row.ReplyTo,
		Subject: row.Subject, Text: row.TextBody, HTML: row.HtmlBody, Unsubscribe: row.Unsubscribe,
	}
	if err := json.Unmarshal(row.Headers, &msg.Header); err != nil {
		return email.Result{Outcome: email.Invalid, Err: fmt.Errorf("herald: reading the email's headers: %w", err)}
	}
	if ctx.Err() != nil {
		return email.Result{Outcome: email.Cancelled, Err: context.Cause(ctx)}
	}
	sendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.sendLimit)
	defer cancel()
	stop := context.AfterFunc(ctx, func() {
		if m.grace < 0 {
			cancel()
			return
		}
		select {
		case <-time.After(m.grace):
			cancel()
		case <-sendCtx.Done():
		}
	})
	defer stop()
	return m.sender.Send(sendCtx, msg)
}

// settle records what came of the send marked at send.SendingAt, and says what the run does
// next. A record that fails, as on a hook's error, is tried again; one that keeps failing
// leaves the answer with the mark, for the next run to record, and is herald's fault.
func (m *Mailer) settle(ctx context.Context, send dbsqlc.LockEmailToSendRow, res email.Result) (Next, error) {
	for try := 1; ; try++ {
		next, err := m.settleOnce(ctx, send, res)
		if err == nil {
			return next, nil
		}
		if try == recordTries || ctx.Err() != nil {
			answer, jerr := json.Marshal(answerOf(res))
			if jerr == nil {
				jerr = m.queries.StoreEmailAnswer(ctx, m.conn(), dbsqlc.StoreEmailAnswerParams{ID: send.ID, SendingAt: send.SendingAt, Answer: answer})
			}
			if jerr != nil {
				m.logger.ErrorContext(ctx, "herald: an email's answer couldn't be kept, and the send will be taken for lost", "email", EmailID(send.ID), "error", jerr)
			}
			return Next{}, err
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Duration(try) * time.Second):
		}
	}
}

func (m *Mailer) settleOnce(ctx context.Context, send dbsqlc.LockEmailToSendRow, res email.Result) (Next, error) {
	next := Next{Kind: NextDone}
	err := m.inTx(ctx, func(tx pgx.Tx) error {
		row, err := m.queries.LockEmailSent(ctx, m.on(tx), dbsqlc.LockEmailSentParams{ID: send.ID, SendingAt: send.SendingAt, Now: m.clock()})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // settled by another run, as abandoned
		}
		if err != nil {
			return err
		}
		next, err = m.record(ctx, tx, row, res)
		return err
	})
	if err != nil {
		return Next{}, err
	}
	return next, nil
}

func (m *Mailer) record(ctx context.Context, tx pgx.Tx, row dbsqlc.LockEmailSentRow, res email.Result) (Next, error) {
	now := row.Now
	q := m.on(tx)
	outcome := SettledEmail{ID: EmailID(row.ID), Tenant: Tenant(row.Tenant), Recipient: row.Recipient, Err: res.Err}
	if row.State == dbsqlc.EmailStateUnknown {
		// A late answer that settles the email replaces the guess; one that would send it
		// again can't, as it was given up on.
		switch res.Outcome {
		case email.Accepted, email.Refused, email.Rejected, email.Invalid:
		default:
			return Next{Kind: NextDone}, nil
		}
		if res.Step.Relay() {
			return Next{Kind: NextDone}, nil
		}
	}
	answered := row.Attempts + 1
	switch {
	case res.Outcome == email.Accepted:
		if err := m.settleEmail(ctx, q, settleParams(row.ID, dbsqlc.EmailStateAccepted, nil, answered, now, res)); err != nil {
			return Next{}, err
		}
		ended, err := m.queries.RelayAccepted(ctx, q)
		if err != nil {
			return Next{}, err
		}
		if len(ended) > 0 && m.hooks.OnRelayRecovered != nil {
			spell := ended[0]
			r := Relay{Holds: int(spell.Holds), Err: spell.LastError}
			if spell.HeldUntil != nil {
				r.HeldUntil = *spell.HeldUntil
			}
			if spell.HeldSince != nil {
				r.HeldSince = *spell.HeldSince
			}
			if err := m.hooks.OnRelayRecovered(ctx, tx, r); err != nil {
				return Next{}, err
			}
		}
		return Next{Kind: NextDone}, nil
	case res.Outcome == email.Cancelled:
		return Next{Kind: NextWait}, m.clear(ctx, q, row.ID, now, now, res)
	case res.Outcome == email.Invalid:
		return m.failNext(ctx, tx, row.ID, row.Attempts, now, outcome, EmailFailureInvalid, &res)
	case res.Step.Relay():
		return m.holdRelay(ctx, tx, row.ID, now, res)
	case res.Outcome == email.Deferred:
		if int(answered) > len(m.retry) {
			return m.failNext(ctx, tx, row.ID, answered, now, outcome, EmailFailureExhausted, &res)
		}
		wait := m.retry[answered-1]
		p := settleParams(row.ID, dbsqlc.EmailStateQueued, nil, answered, now, res)
		p.NextAttemptAt = now.Add(wait)
		if err := m.settleEmail(ctx, q, p); err != nil {
			return Next{}, err
		}
		return Next{Kind: NextRetry, After: wait, Err: res.Err}, nil
	case res.Outcome == email.Rejected:
		if res.Status.Cause() == email.CauseAddress {
			if _, err := m.queries.SuppressEmailAddress(ctx, q, dbsqlc.SuppressEmailAddressParams{
				Address: row.Recipient, Reason: dbsqlc.EmailSuppressionReasonRejected, EmailID: &row.ID,
				Detail: errText(res.Err), Now: &now,
			}); err != nil {
				return Next{}, err
			}
		}
		return m.failNext(ctx, tx, row.ID, answered, now, outcome, EmailFailureRejected, &res)
	case res.Outcome == email.Refused:
		return m.failNext(ctx, tx, row.ID, answered, now, outcome, EmailFailureRefused, &res)
	default: // email.Unknown
		if err := m.settleEmail(ctx, q, settleParams(row.ID, dbsqlc.EmailStateUnknown, nil, answered, now, res)); err != nil {
			return Next{}, err
		}
		if m.hooks.OnEmailUnknown != nil {
			outcome.State = EmailUnknown
			if err := m.hooks.OnEmailUnknown(ctx, tx, outcome); err != nil {
				return Next{}, err
			}
		}
		return Next{Kind: NextDone}, nil
	}
}

// holdRelay holds the relay after a send it couldn't be reached, secured or logged in for,
// and sends the email again once the hold is over, counting nothing.
func (m *Mailer) holdRelay(ctx context.Context, tx pgx.Tx, id uuid.UUID, now time.Time, res email.Result) (Next, error) {
	q := m.on(tx)
	h, err := m.queries.HoldRelay(ctx, q, dbsqlc.HoldRelayParams{Now: now, Base: relayHold, Most: maxHold, LastError: errText(res.Err)})
	if err != nil {
		return Next{}, err
	}
	if err := m.clear(ctx, q, id, now, h.HeldUntil, res); err != nil {
		return Next{}, err
	}
	if h.Began && m.hooks.OnRelayHeld != nil {
		if err := m.hooks.OnRelayHeld(ctx, tx, Relay{HeldUntil: h.HeldUntil, HeldSince: now, Holds: 1, Err: errText(res.Err)}); err != nil {
			return Next{}, err
		}
	}
	held := h.HeldUntil.Sub(now)
	return Next{Kind: NextWait, After: held + rand.N(held)}, nil
}

func (m *Mailer) clear(ctx context.Context, q templated, id uuid.UUID, now, next time.Time, res email.Result) error {
	p := settleParams(id, dbsqlc.EmailStateQueued, nil, 0, now, res)
	return m.queries.ClearEmailSending(ctx, q, dbsqlc.ClearEmailSendingParams{
		ID: id, NextAttemptAt: next, Code: p.Code, Status: p.Status, Step: p.Step, Error: p.Error, Now: now,
	})
}

func (m *Mailer) fail(ctx context.Context, tx pgx.Tx, id uuid.UUID, attempts int32, now time.Time, outcome SettledEmail, f EmailFailure, res *email.Result) (Next, *dbsqlc.LockEmailToSendRow, error) {
	next, err := m.failNext(ctx, tx, id, attempts, now, outcome, f, res)
	return next, nil, err
}

func (m *Mailer) failNext(ctx context.Context, tx pgx.Tx, id uuid.UUID, attempts int32, now time.Time, outcome SettledEmail, f EmailFailure, res *email.Result) (Next, error) {
	var r email.Result
	if res != nil {
		r = *res
	}
	failure := dbsqlc.EmailFailure(f)
	if err := m.settleEmail(ctx, m.on(tx), settleParams(id, dbsqlc.EmailStateFailed, &failure, attempts, now, r)); err != nil {
		return Next{}, err
	}
	outcome.State, outcome.Failure = EmailFailed, f
	if m.hooks.OnEmailFailed != nil {
		if err := m.hooks.OnEmailFailed(ctx, tx, outcome); err != nil {
			return Next{}, err
		}
	}
	return Next{Kind: NextDone, Err: fmt.Errorf("herald: the email failed as %s: %w", f, cmpErr(r.Err, errors.New(string(f))))}, nil
}

func (m *Mailer) unknown(ctx context.Context, tx pgx.Tx, id uuid.UUID, attempts int32, now time.Time, outcome SettledEmail, cause error) error {
	if err := m.settleEmail(ctx, m.on(tx), settleParams(id, dbsqlc.EmailStateUnknown, nil, attempts, now, email.Result{Err: cause})); err != nil {
		return err
	}
	if m.hooks.OnEmailUnknown == nil {
		return nil
	}
	outcome.State, outcome.Err = EmailUnknown, cause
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
