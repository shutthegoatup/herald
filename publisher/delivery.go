package publisher

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/store"
	"github.com/shutthegoatup/herald/webhooks"
)

// MessageID identifies a message. It is the webhook-id every endpoint receives the message
// with, on every attempt, so consumers can drop duplicates.
type MessageID string

// PublishOptions are a Publish's choices. There are none yet: it is there so one can be
// added without changing Publish.
type PublishOptions struct{}

// envelope is the payload the spec recommends.
type envelope struct {
	Type      string    `json:"type"`
	Timestamp time.Time `json:"timestamp"`
	Data      any       `json:"data"`
}

// Publish stores a message of the event type for the tenant and queues a delivery of it to
// each of the tenant's enabled endpoints that subscribe to the type, all in one
// transaction: the caller's, through With. data builds the payload, and is called only if
// one of the tenant's endpoints subscribes, enabled or not. If none does, nothing is
// stored and the id is empty: an endpoint that subscribes later can't be sent it. The
// message is kept for subscribers that are disabled, so it can be sent to them later.
func (c *Client) Publish(ctx context.Context, tenant herald.Tenant, eventType EventType, data func() (any, error), _ PublishOptions) (MessageID, error) {
	if !store.ValidTenant(tenant) {
		return "", herald.ErrInvalidTenant
	}
	if eventType == AllEvents || !eventType.valid() {
		return "", ErrInvalidEventType
	}
	var id MessageID
	err := c.db.InTx(ctx, func(tx pgx.Tx) error {
		subscribed, err := c.queries.SubscribedEndpoints(ctx, c.db.On(tx), dbsqlc.SubscribedEndpointsParams{
			Tenant: string(tenant), EventType: string(eventType), Now: c.db.Clock(),
		})
		if err != nil || len(subscribed) == 0 {
			return err
		}
		payload, err := data()
		if err != nil {
			return err
		}
		at := subscribed[0].Now
		body, err := json.Marshal(envelope{Type: string(eventType), Timestamp: at, Data: payload})
		if err != nil {
			return fmt.Errorf("herald: encoding the message: %w", err)
		}
		id = MessageID("msg_" + uuid.NewV7().String())
		if err := c.queries.InsertMessage(ctx, c.db.On(tx), dbsqlc.InsertMessageParams{
			ID: string(id), Tenant: string(tenant), EventType: string(eventType), Body: body, CreatedAt: at,
		}); err != nil {
			return err
		}
		var endpoints []uuid.UUID
		for _, e := range subscribed {
			if EndpointState(e.State) == EndpointEnabled {
				endpoints = append(endpoints, e.ID)
			}
		}
		return c.queueDeliveries(ctx, tx, id, endpoints, at)
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

// queueDeliveries inserts a delivery of the message to each endpoint, and queues its run.
func (c *Client) queueDeliveries(ctx context.Context, tx pgx.Tx, message MessageID, endpoints []uuid.UUID, at time.Time) error {
	if len(endpoints) == 0 {
		return nil
	}
	ids, runs := make([]uuid.UUID, len(endpoints)), make([]uuid.UUID, len(endpoints))
	for i := range endpoints {
		ids[i], runs[i] = uuid.NewV7(), uuid.NewV7()
	}
	if err := c.queries.InsertDeliveries(ctx, c.db.On(tx), dbsqlc.InsertDeliveriesParams{
		Ids: ids, RunIds: runs, MessageID: string(message), EndpointIds: endpoints, CreatedAt: at,
	}); err != nil {
		return err
	}
	return c.queue.Enqueue(ctx, tx, runsNow(runs))
}

// runsNow is a run due now for each id.
func runsNow(ids []uuid.UUID) []herald.Run {
	out := make([]herald.Run, len(ids))
	for i, id := range ids {
		out[i] = herald.Run{ID: herald.RunID(id)}
	}
	return out
}

// Attempt makes the run's attempt at its delivery, if it is due and still wanted, records
// it, and says what the queue does next: Prepare, the POST and Record, in this process. An
// error is herald's own: see FaultWait.
func (c *Client) Attempt(ctx context.Context, run herald.RunID) (herald.Next, error) {
	return Via(c, c.sender).Attempt(ctx, run)
}

// Abandon fails the runs' deliveries as abandoned, those still queued on those runs: their
// queue gave up on them. A queue calls it for each run it gives up on; a delivery that is
// no longer queued, or was sent again since, is left alone, so calling it again is
// harmless. Each run is abandoned in its own transaction, so one that fails, as on an
// OnDeliveryFailed error, holds up none of the others: in a client bound to a transaction
// by With, a savepoint of it.
func (c *Client) Abandon(ctx context.Context, runs ...herald.RunID) error {
	if len(runs) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, len(runs))
	for i, r := range runs {
		ids[i] = uuid.UUID(r)
	}
	queued, err := c.queries.QueuedRuns(ctx, c.db.Conn(), ids)
	if err != nil {
		return err
	}
	var errs []error
	for _, r := range queued {
		err := c.db.InTx(ctx, func(tx pgx.Tx) error {
			gone, err := c.queries.AbandonDelivery(ctx, c.db.On(tx), dbsqlc.AbandonDeliveryParams{RunID: r, Now: c.db.Clock()})
			if err != nil || c.hooks.OnDeliveryFailed == nil {
				return err
			}
			for _, d := range gone {
				if err := c.hooks.OnDeliveryFailed(ctx, tx, FailedDelivery{
					Tenant: herald.Tenant(d.Tenant), Endpoint: EndpointID(d.EndpointID), Message: MessageID(d.MessageID), EventType: EventType(d.EventType), Test: d.Test,
					Failure: DeliveryFailureAbandoned, Err: errQueueGaveUp,
				}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("herald: abandoning run %v: %w", herald.RunID(r), err))
		}
	}
	return errors.Join(errs...)
}

// unrecordedWait is how long to wait before sending again an attempt that was sent and
// never recorded, given how many before it went unrecorded: FaultWait, doubling each time
// to at most maxUnrecordedWait.
func unrecordedWait(before int32) time.Duration {
	if before >= 7 { // 30s << 7 is past maxUnrecordedWait
		return maxUnrecordedWait
	}
	return min(herald.FaultWait<<before, maxUnrecordedWait)
}

const maxUnrecordedWait = time.Hour

// RunKind is herald.RunWebhook.
func (c *Client) RunKind() herald.RunKind { return herald.RunWebhook }

// MaxAttempts is the most attempts one run of a delivery makes: the first and its retries.
// A delivery sent again starts a new run.
func (c *Client) MaxAttempts() int {
	if c.retry.Schedule == nil {
		return len(webhooks.SpecSchedule()) + 1
	}
	return len(c.retry.Schedule) + 1
}

// Prepare signs the run's attempt at its delivery, for a POST that may be made in another
// process, if the attempt is due and still wanted. Otherwise it settles the run, as when
// the delivery was sent again since or its endpoint was disabled, and says what the run
// does next. An error is herald's own: see FaultWait.
func (c *Client) Prepare(ctx context.Context, run herald.RunID) (Prepared, error) {
	d, err := c.queries.DeliveryToAttempt(ctx, c.db.Conn(), dbsqlc.DeliveryToAttemptParams{RunID: uuid.UUID(run), Now: c.db.Clock()})
	read := time.Now()
	if errors.Is(err, pgx.ErrNoRows) {
		return settled(herald.Next{Kind: herald.NextDone}) // sent again since, or deleted with its endpoint or message
	}
	if err != nil {
		return Prepared{}, err
	}
	if d.Status != dbsqlc.DeliveryStatusQueued {
		return settled(herald.Next{Kind: herald.NextDone}) // a re-run of a delivery already settled
	}
	if wait := d.NextAttemptAt.Sub(d.Now); wait > 0 {
		return settled(herald.Next{Kind: herald.NextWait, After: wait}) // run early, as after a lost lease
	}
	// herald's own faults hold the delivery up from when the first began until an attempt
	// is recorded, an attempt sent and never recorded among them; past FaultLimit it's
	// abandoned.
	since := cmp.Or(d.FaultingSince, d.PostedAt)
	pastLimit := since != nil && c.faultLimit >= 0 && d.Now.Sub(*since) > c.faultLimit
	// A fault may be the run's deadline, so what it writes outlives the run. A run stopped,
	// cancelled without a deadline, is no fault, and writes nothing.
	abandon := func(cause error) (Prepared, error) {
		ctx, cancel := store.Outlive(ctx)
		defer cancel()
		why := fmt.Errorf("herald: faults held the delivery up for longer than FaultLimit: %w", cause)
		next, err := c.record(ctx, run, d.Attempts, func(tx pgx.Tx, l dbsqlc.LockQueuedDeliveryRow, _ EndpointState) (herald.Next, error) {
			return c.failDelivery(ctx, tx, l.ID, d.Attempts, dbsqlc.DeliveryFailureAbandoned, l.Now, why)
		})
		if err != nil {
			return Prepared{}, fmt.Errorf("%w; abandoning it: %w", cause, err)
		}
		return settled(next)
	}
	fault := func(cause error) (Prepared, error) {
		if errors.Is(ctx.Err(), context.Canceled) {
			return Prepared{}, cause
		}
		if pastLimit {
			return abandon(cause)
		}
		ctx, cancel := store.Outlive(ctx)
		defer cancel()
		if err := c.queries.MarkFaulting(ctx, c.db.Conn(), dbsqlc.MarkFaultingParams{RunID: uuid.UUID(run), Attempts: d.Attempts, Now: &d.Now}); err != nil {
			return Prepared{}, fmt.Errorf("%w; marking it: %w", cause, err)
		}
		return Prepared{}, cause
	}
	if d.HeldUntil != nil && !d.Test && EndpointState(d.EndpointState) == EndpointEnabled {
		// Released over as long again, so a backlog doesn't all come back at once.
		if held := d.HeldUntil.Sub(d.Now); held > 0 {
			wait := held + rand.N(held)
			// The receiver's hold is no fault of herald's: the fault clock starts again once
			// the delivery is released from it.
			if since != nil {
				if err := c.queries.HoldFaultClock(ctx, c.db.Conn(), dbsqlc.HoldFaultClockParams{RunID: uuid.UUID(run), Attempts: d.Attempts, Released: d.Now.Add(wait)}); err != nil {
					return fault(err)
				}
			}
			return settled(herald.Next{Kind: herald.NextWait, After: wait})
		}
	}
	if d.PostedAt != nil {
		if pastLimit {
			return abandon(errUnrecorded)
		}
		// Sent again, as at least once demands, but further apart each time.
		if wait := unrecordedWait(d.Unrecorded) - d.Now.Sub(*d.PostedAt); wait > 0 {
			return settled(herald.Next{Kind: herald.NextWait, After: wait})
		}
	}
	if !d.Test && c.hooks.StillWanted != nil {
		wanted, err := c.hooks.StillWanted(ctx, WantedMessage{ID: MessageID(d.MessageID), Tenant: herald.Tenant(d.Tenant), EventType: EventType(d.EventType), Body: bytes.Clone(d.Body)})
		if err != nil {
			return fault(fmt.Errorf("herald: StillWanted: %w", err))
		}
		if !wanted {
			next, err := c.record(ctx, run, d.Attempts, func(tx pgx.Tx, l dbsqlc.LockQueuedDeliveryRow, _ EndpointState) (herald.Next, error) {
				return c.failDelivery(ctx, tx, l.ID, d.Attempts, dbsqlc.DeliveryFailureUnwanted, l.Now, errUnwanted)
			})
			if err != nil {
				return fault(err)
			}
			return settled(next)
		}
	}
	if EndpointState(d.EndpointState) != EndpointEnabled && !d.Test {
		next, err := c.record(ctx, run, d.Attempts, func(tx pgx.Tx, l dbsqlc.LockQueuedDeliveryRow, state EndpointState) (herald.Next, error) {
			if state == EndpointEnabled {
				return herald.Next{Kind: herald.NextWait}, nil // enabled again since it was read: look again
			}
			return c.failDelivery(ctx, tx, l.ID, d.Attempts, dbsqlc.DeliveryFailureEndpointDisabled, l.Now, errEndpointDisabled)
		})
		if err != nil {
			return fault(err)
		}
		return settled(next)
	}
	secrets, err := c.liveSecrets(ctx, c.db.Conn(), SecretOwner{Tenant: herald.Tenant(d.Tenant), Endpoint: EndpointID(d.EndpointID)})
	if err != nil {
		return fault(err)
	}
	t := Ticket{run: run, seen: d.Attempts, endpointSeen: d.EndpointRevision, started: d.Now}
	if t.mac, err = c.ticketMAC(ctx, t); err != nil {
		return fault(err)
	}
	// The database's clock, as the envelope's: a receiver checks the time against its own,
	// and a host's clock may be off. Moved on by the time spent since it was read, such
	// as in StillWanted, so the signature isn't stale when it's sent.
	signed := d.Now.Add(time.Since(read))
	h, err := webhooks.Sign(d.MessageID, signed, d.Body, secrets)
	if err == nil {
		// Checked here too, so a worker's Sender can't post where this client's wouldn't.
		_, err = c.sender.ParseURL(d.Url)
	}
	if err != nil {
		next, err := c.Record(ctx, t, webhooks.Result{Outcome: webhooks.Refused, Err: err})
		if err != nil {
			return fault(err)
		}
		return settled(next)
	}
	marked, err := c.queries.MarkPosting(ctx, c.db.Conn(), dbsqlc.MarkPostingParams{RunID: uuid.UUID(run), Attempts: d.Attempts, Now: &d.Now})
	if err != nil {
		return fault(err) // nothing is sent that can't be known to have been
	}
	if marked == 0 {
		return settled(herald.Next{Kind: herald.NextWait}) // settled or sent again since it was read: look again
	}
	return Prepared{Kind: PreparedPost, Request: Request{
		URL: d.Url, Header: h, Body: d.Body, Ticket: t, expires: time.Now().Add(RequestLifetime), // this host's clock, as Post reads
	}}, nil
}

func settled(next herald.Next) (Prepared, error) {
	return Prepared{Kind: PreparedSettled, Next: next}, nil
}

var (
	errQueueGaveUp      = errors.New("herald: the queue gave up on the delivery's run")
	errUnrecorded       = errors.New("herald: the delivery was prepared to be sent, and may have been, but was never recorded")
	errEndpointDisabled = errors.New("herald: the endpoint was disabled")
	errUnwanted         = errors.New("herald: the message is no longer wanted")
)

// Record records the attempt the ticket's Request made, and says what the run does next.
// An attempt not made, its Result Cancelled, records nothing and returns an error, so the
// run is made again. A ticket whose run has moved on, because another run recorded first or
// the delivery was sent again, records nothing either. An error is herald's own: see
// FaultWait.
func (c *Client) Record(ctx context.Context, t Ticket, res webhooks.Result) (herald.Next, error) {
	want, err := c.ticketMAC(ctx, t)
	if err != nil {
		return herald.Next{}, err
	}
	if t.run == (herald.RunID{}) || !hmac.Equal(t.mac, want) {
		return herald.Next{}, ErrInvalidTicket
	}
	switch res.Outcome {
	case webhooks.Delivered, webhooks.Failed, webhooks.Throttled, webhooks.Gone, webhooks.Refused:
	case webhooks.Cancelled:
		return herald.Next{}, fmt.Errorf("herald: the attempt wasn't made: %w", cmp.Or(res.Err, errNotMade))
	default:
		return herald.Next{}, fmt.Errorf("herald: recording an attempt with outcome %v", res.Outcome)
	}
	// The answer came, so the record outlives the caller's cancellation, though not its
	// deadline: an attempt not recorded is made again. Via tries again if this fails.
	ctx, cancel := detach(ctx, store.RecordTimeout)
	defer cancel()
	return c.record(ctx, t.run, t.seen, func(tx pgx.Tx, l dbsqlc.LockQueuedDeliveryRow, state EndpointState) (herald.Next, error) {
		return c.settle(ctx, tx, attempt{Ticket: t, delivery: l.ID, endpoint: l.EndpointID, roundBase: l.RoundBase, test: l.Test, res: res}, state, l.Now)
	})
}

// detach outlives ctx's cancellation but not its deadline, for at most d.
func detach(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(d)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	return context.WithDeadline(context.WithoutCancel(ctx), deadline)
}

// ticketMAC authenticates the ticket's fields with the schema's ticket key, read once.
func (c *Client) ticketMAC(ctx context.Context, t Ticket) ([]byte, error) {
	// A key read in the caller's transaction isn't kept: it may be one rolled back with
	// the migration that wrote it.
	key, err := c.key.load(ctx, !c.db.BoundToTx(), func(ctx context.Context) ([]byte, error) {
		return c.queries.TicketKey(ctx, c.db.Conn())
	})
	if err != nil {
		return nil, err
	}
	m := hmac.New(sha256.New, key)
	m.Write([]byte(t.fields()))
	return m.Sum(nil), nil
}

// ticketKey is the schema's ticket key, read the first time it's needed and kept.
type ticketKey struct {
	mu  sync.Mutex
	key []byte
}

func (k *ticketKey) load(ctx context.Context, keep bool, read func(context.Context) ([]byte, error)) ([]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.key != nil {
		return k.key, nil
	}
	key, err := read(ctx)
	if err != nil {
		return nil, fmt.Errorf("herald: reading the ticket key: %w", err)
	}
	if keep {
		k.key = key
	}
	return key, nil
}

var errNotMade = errors.New("herald: cancelled")

// record runs fn in a transaction holding the run's delivery, if it is still queued with
// seen attempts, with its endpoint's state now. If it isn't, another run got there first,
// and this one runs again to see what that left: ending it here could strand a delivery
// the other run left queued.
func (c *Client) record(ctx context.Context, run herald.RunID, seen int32, fn func(tx pgx.Tx, l dbsqlc.LockQueuedDeliveryRow, state EndpointState) (herald.Next, error)) (herald.Next, error) {
	v := herald.Next{Kind: herald.NextWait}
	err := c.db.InTx(ctx, func(tx pgx.Tx) error {
		locked, err := c.queries.LockQueuedDelivery(ctx, c.db.On(tx), dbsqlc.LockQueuedDeliveryParams{RunID: uuid.UUID(run), Attempts: seen, Now: c.db.Clock()})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		state, err := c.queries.LockEndpointState(ctx, c.db.On(tx), locked.EndpointID)
		if err != nil {
			return err
		}
		v, err = fn(tx, locked, EndpointState(state))
		return err
	})
	if err != nil {
		return herald.Next{}, err
	}
	return v, nil
}

// attempt is one POST of a delivery, made and being recorded: its ticket, what the
// delivery holds, read under the record's lock, and the result.
type attempt struct {
	Ticket
	delivery, endpoint uuid.UUID
	// roundBase is the attempts made before this run of retries began.
	roundBase int32
	// test is a test message's attempt: made once, whatever the endpoint's state, and
	// never counted against it.
	test bool
	res  webhooks.Result
}

// n is the attempt's number.
func (a attempt) n() int32 { return a.seen + 1 }

// settle records the attempt and its outcome, and says what the run does next. state is the
// endpoint's now, which a concurrent attempt or the application may have changed.
func (c *Client) settle(ctx context.Context, tx pgx.Tx, a attempt, state EndpointState, now time.Time) (herald.Next, error) {
	q := c.db.On(tx)
	if err := c.queries.InsertAttempt(ctx, q, dbsqlc.InsertAttemptParams{
		DeliveryID: a.delivery,
		N:          a.n(),
		StartedAt:  a.started,
		Duration:   a.res.Duration,
		Outcome:    attemptOutcome(a.res.Outcome),
		HttpStatus: int32(a.res.Status), //nolint:gosec // an HTTP status
		Error:      store.ErrorText(a.res.Err),
		// A Result from another process may carry more than a Sender keeps.
		Body: nonNil(a.res.Body[:min(len(a.res.Body), webhooks.MaxKeepBody)]),
	}); err != nil {
		return herald.Next{}, err
	}
	if a.test {
		return c.settleTest(ctx, tx, a, now)
	}
	switch a.res.Outcome {
	case webhooks.Delivered:
		if err := c.queries.DeliveryDelivered(ctx, q, dbsqlc.DeliveryDeliveredParams{ID: a.delivery, Attempts: a.n(), Now: &now}); err != nil {
			return herald.Next{}, err
		}
		if err := c.queries.EndpointAccepted(ctx, q, dbsqlc.EndpointAcceptedParams{ID: a.endpoint, Seen: a.endpointSeen}); err != nil {
			return herald.Next{}, err
		}
		recovered, err := c.queries.EndpointSucceeded(ctx, q, dbsqlc.EndpointSucceededParams{ID: a.endpoint, Seen: a.endpointSeen})
		if err != nil {
			return herald.Next{}, err
		}
		if len(recovered) == 1 && c.hooks.OnEndpointRecovered != nil {
			if err := c.hooks.OnEndpointRecovered(ctx, tx, endpointFrom(recovered[0])); err != nil {
				return herald.Next{}, err
			}
		}
		return herald.Next{Kind: herald.NextDone}, nil
	case webhooks.Refused:
		return c.failDelivery(ctx, tx, a.delivery, a.n(), dbsqlc.DeliveryFailureRefused, now, a.res.Err)
	}
	if state != EndpointEnabled {
		return c.failDelivery(ctx, tx, a.delivery, a.n(), dbsqlc.DeliveryFailureEndpointDisabled, now, a.res.Err)
	}
	switch a.res.Outcome {
	case webhooks.Gone:
		disabled, err := c.disable(ctx, tx, a, EndpointGone, now)
		if err != nil {
			return herald.Next{}, err
		}
		if disabled {
			return c.failDelivery(ctx, tx, a.delivery, a.n(), dbsqlc.DeliveryFailureGone, now, a.res.Err)
		}
		// The endpoint changed or was disabled meanwhile: retry, and the next attempt sees
		// which.
		return c.retryLater(ctx, tx, a, now)
	}
	if a.res.RetryAfter > 0 || a.res.Outcome == webhooks.Throttled {
		if err := c.queries.HoldEndpoint(ctx, q, dbsqlc.HoldEndpointParams{
			ID: a.endpoint, Seen: a.endpointSeen, Now: now, Asked: asked(a.res), Base: throttleHold, Most: maxHold,
		}); err != nil {
			return herald.Next{}, err
		}
	}
	if a.res.Status == http.StatusTooManyRequests {
		// A receiver answering 429 is up, and asking for less: it isn't failing. A 502 or
		// 504 may be a proxy before one that is down, so they count.
		return c.retryLater(ctx, tx, a, now)
	}
	failing, err := c.queries.EndpointFailing(ctx, q, dbsqlc.EndpointFailingParams{
		ID: a.endpoint, Seen: a.endpointSeen, Now: now, Quiet: c.quiet, DisableAfter: c.disableAfter,
	})
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return herald.Next{}, err
	}
	if failing.Started && c.hooks.OnEndpointFailing != nil {
		e, err := c.queries.EndpointByID(ctx, q, a.endpoint)
		if err != nil {
			return herald.Next{}, err
		}
		if err := c.hooks.OnEndpointFailing(ctx, tx, endpointFrom(e)); err != nil {
			return herald.Next{}, err
		}
	}
	if failing.Overdue {
		// EndpointFailing found the endpoint unchanged and now holds it, so if this doesn't
		// disable it, a concurrent attempt has: the delivery fails either way.
		if _, err := c.disable(ctx, tx, a, EndpointFailed, now); err != nil {
			return herald.Next{}, err
		}
		return c.failDelivery(ctx, tx, a.delivery, a.n(), dbsqlc.DeliveryFailureEndpointDisabled, now, a.res.Err)
	}
	return c.retryLater(ctx, tx, a, now)
}

// The spec asks for throttling on 429, 502 and 504, and for Retry-After to be taken into
// account: either holds the endpoint.
const (
	// throttleHold is how long a throttled answer without a Retry-After first holds its
	// endpoint; each hold after, until it accepts a delivery, is twice as long, so an
	// endpoint that throttles for ever is tried less and less often.
	throttleHold = 30 * time.Second
	// maxHold bounds a hold, so a Retry-After can't stall an endpoint's deliveries for
	// long: each is still retried no sooner than its Retry-After asks, to the schedule's
	// longest wait.
	maxHold = time.Hour
)

// asked is how long the answer's Retry-After holds its endpoint, to at most maxHold; nil
// without one.
func asked(res webhooks.Result) *time.Duration {
	if res.RetryAfter <= 0 {
		return nil
	}
	d := min(res.RetryAfter, maxHold)
	return &d
}

// retryLater schedules the delivery's next attempt, or fails it once the schedule is spent.
func (c *Client) retryLater(ctx context.Context, tx pgx.Tx, a attempt, now time.Time) (herald.Next, error) {
	wait, ok := c.retry.Next(int(a.n()-a.roundBase), a.res.RetryAfter)
	if !ok {
		return c.failDelivery(ctx, tx, a.delivery, a.n(), dbsqlc.DeliveryFailureExhausted, now, a.res.Err)
	}
	if err := c.queries.DeliveryRetrying(ctx, c.db.On(tx), dbsqlc.DeliveryRetryingParams{
		ID: a.delivery, Attempts: a.n(), NextAttemptAt: now.Add(wait), Now: now,
	}); err != nil {
		return herald.Next{}, err
	}
	return herald.Next{Kind: herald.NextRetry, After: wait, Err: a.res.Err}, nil
}

// settleTest ends a test message's delivery on its only attempt, leaving the endpoint as
// it was.
func (c *Client) settleTest(ctx context.Context, tx pgx.Tx, a attempt, now time.Time) (herald.Next, error) {
	failure := dbsqlc.DeliveryFailureExhausted
	switch a.res.Outcome {
	case webhooks.Delivered:
		return herald.Next{Kind: herald.NextDone}, c.queries.DeliveryDelivered(ctx, c.db.On(tx), dbsqlc.DeliveryDeliveredParams{ID: a.delivery, Attempts: a.n(), Now: &now})
	case webhooks.Refused:
		failure = dbsqlc.DeliveryFailureRefused
	case webhooks.Gone:
		failure = dbsqlc.DeliveryFailureGone
	}
	return c.failDelivery(ctx, tx, a.delivery, a.n(), failure, now, a.res.Err)
}

func (c *Client) failDelivery(ctx context.Context, tx pgx.Tx, id uuid.UUID, attempts int32, f dbsqlc.DeliveryFailure, now time.Time, cause error) (herald.Next, error) {
	d, err := c.queries.DeliveryFailed(ctx, c.db.On(tx), dbsqlc.DeliveryFailedParams{ID: id, Failure: &f, Attempts: attempts, Now: now})
	if err != nil {
		return herald.Next{}, err
	}
	if c.hooks.OnDeliveryFailed != nil {
		if err := c.hooks.OnDeliveryFailed(ctx, tx, FailedDelivery{
			Tenant: herald.Tenant(d.Tenant), Endpoint: EndpointID(d.EndpointID), Message: MessageID(d.MessageID), EventType: EventType(d.EventType), Test: d.Test,
			Failure: DeliveryFailure(f), Err: cause,
		}); err != nil {
			return herald.Next{}, err
		}
	}
	return herald.Next{Kind: herald.NextDone, Err: fmt.Errorf("herald: delivery failed (%s): %w", f, cause)}, nil
}

// disable disables the attempt's endpoint for state, and tells OnEndpointDisabled, if the
// endpoint is still enabled and unchanged since the attempt read it.
func (c *Client) disable(ctx context.Context, tx pgx.Tx, a attempt, state EndpointState, now time.Time) (bool, error) {
	row, err := c.queries.DisableEndpointFor(ctx, c.db.On(tx), dbsqlc.DisableEndpointForParams{
		ID: a.endpoint, Seen: a.endpointSeen, State: dbsqlc.EndpointState(state), Now: now,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if c.hooks.OnEndpointDisabled != nil {
		if err := c.hooks.OnEndpointDisabled(ctx, tx, endpointFrom(row)); err != nil {
			return false, err
		}
	}
	return true, nil
}

func attemptOutcome(o webhooks.Outcome) dbsqlc.AttemptOutcome {
	switch o {
	case webhooks.Delivered:
		return dbsqlc.AttemptOutcomeDelivered
	case webhooks.Throttled:
		return dbsqlc.AttemptOutcomeThrottled
	case webhooks.Gone:
		return dbsqlc.AttemptOutcomeGone
	case webhooks.Refused:
		return dbsqlc.AttemptOutcomeRefused
	default:
		return dbsqlc.AttemptOutcomeFailed
	}
}

// nonNil is b, or empty rather than nil: pgx sends a nil slice as NULL.
func nonNil(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}
