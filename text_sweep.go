package herald

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/engine"
)

// TextLookup asks the provider what came of a text, for one whose callbacks haven't come:
// as twilio.API does.
type TextLookup interface {
	LookupText(ctx context.Context, t SentText) (LookedUpText, error)
}

// SentText is a text Sweep asks the provider about.
type SentText struct {
	ID        TextID
	Recipient string
	Body      string
	// ProviderID is the provider's id of it, or "" when herald holds none, as for an
	// unknown text, whose answer was lost: the lookup finds it otherwise or not at all.
	// herald doesn't ask about an unknown text with the same body as another it may have
	// sent the number within a day.
	ProviderID string
	// SentAt is when the provider accepted it, or for an unknown one when it was sent.
	SentAt time.Time
}

// LookedUpText is what the provider holds of a text.
type LookedUpText struct {
	// Found says the provider has the text: an unknown one was accepted. A lookup that
	// can't tell the text from another, as two alike to one number, hasn't found it, and
	// returns no events of it either: an event of the text would settle it.
	Found bool
	// ProviderID is the provider's id of the text it found.
	ProviderID string
	// Events are the provider's events of it, as its callbacks would have told them, with
	// the same keys, so one a callback brought too is stored once.
	Events []TextEvent
}

// Sweep asks the provider about up to limit texts whose lookup is due, as Mailer.Sweep
// does of emails: an unknown text it has is accepted under its id, and each is settled by
// the events it holds. A text the provider has no final word for is asked about again on
// the TexterConfig.LookupAfter schedule, and then left; an unknown one it never had stays
// unknown, and isn't sent again. A lookup that fails is tried again sooner, uncounted,
// until it has failed a few times in a row; one wrapping ErrProviderBusy ends the Sweep,
// which returns it. It returns the errors storing what was found, having gone on with
// the rest.
func (t *Texter) Sweep(ctx context.Context, limit int) (Swept, error) {
	if t.lookup == nil {
		return Swept{}, ErrNoLookup
	}
	limit, err := batchSize(limit)
	if err != nil {
		return Swept{}, err
	}
	swept, err := engine.Sweep(ctx, textLookups{t}, t.lookupAfter, limit)
	return Swept(swept), err
}

// sentText is a claimed text, and whether herald can't tell it from another.
type sentText struct {
	SentText
	ambiguous bool
}

// textLookups is the Texter's lookups of the provider, to the engine.
type textLookups struct{ t *Texter }

var _ engine.Lookups[sentText, TextEvent] = textLookups{}

func (l textLookups) Claim(ctx context.Context) (engine.Claim[sentText], bool, error) {
	t := l.t
	row, err := t.queries.ClaimSMSLookup(ctx, t.conn(), dbsqlc.ClaimSMSLookupParams{Lease: lookupLease, Now: t.clock()})
	if errors.Is(err, pgx.ErrNoRows) {
		return engine.Claim[sentText]{}, false, nil
	}
	if err != nil {
		return engine.Claim[sentText]{}, false, err
	}
	of := SentText{ID: TextID(row.ID), Recipient: row.Recipient, Body: row.Body, SentAt: row.SentAt}
	if row.ProviderID != nil {
		of.ProviderID = *row.ProviderID
	}
	return engine.Claim[sentText]{
		ID: row.ID, Lookups: row.Lookups, Failures: row.LookupFailures, LeasedUntil: row.LeasedUntil,
		Now: row.Now, Unknown: row.State == dbsqlc.SmsStateUnknown, Of: sentText{of, row.Ambiguous},
	}, true, nil
}

func (l textLookups) Look(ctx context.Context, c engine.Claim[sentText]) (engine.Found, []TextEvent, error) {
	if c.Of.ambiguous {
		// Whatever the provider matched could be the other text's: it has nothing herald
		// can take for this one's.
		return engine.Found{}, nil, nil
	}
	got, err := l.t.lookup.LookupText(ctx, c.Of.SentText)
	return engine.Found{Yes: got.Found, ProviderID: got.ProviderID}, got.Events, err
}

func (l textLookups) LookFailed(ctx context.Context, c engine.Claim[sentText], err error) {
	l.t.logger.WarnContext(ctx, "herald: looking a text up failed, and is tried again", "text", c.ID, "failures", c.Failures+1, "error", err)
}

func (l textLookups) Store(ctx context.Context, c engine.Claim[sentText], ev TextEvent) (bool, error, error) {
	if ev.Message == (TextID{}) {
		ev.Message = c.Of.ID
	}
	stored, err := l.t.RecordEvent(ctx, ev)
	if errors.Is(err, ErrInvalidEvent) {
		l.t.logger.ErrorContext(ctx, "herald: the provider's lookup gave an invalid event", "text", c.ID, "error", err)
		return false, err, nil
	}
	if err != nil {
		return false, nil, fmt.Errorf("herald: recording what the provider has of text %s: %w", c.ID, err)
	}
	return stored, nil, nil
}

func (l textLookups) AcceptUnknown(ctx context.Context, c engine.Claim[sentText], found engine.Found) (bool, error) {
	p := dbsqlc.AcceptUnknownSMSParams{ID: c.ID, Now: c.Now}
	if found.ProviderID != "" {
		p.ProviderID = &found.ProviderID
	}
	n, err := l.t.queries.AcceptUnknownSMS(ctx, l.t.conn(), p)
	return n > 0, err
}

func (l textLookups) End(ctx context.Context, c engine.Claim[sentText], end engine.End) error {
	return l.t.queries.EndSMSLookup(ctx, l.t.conn(), dbsqlc.EndSMSLookupParams{
		ID: c.ID, Lookups: c.Lookups, LeasedUntil: c.LeasedUntil,
		Counted: end.Counted, Failures: end.Failures, LookupAt: end.LookupAt,
	})
}

// PrunedTexts is what a batch of Texter.Prune deleted.
type PrunedTexts struct {
	Messages int
	// Events counts the provider's events deleted, applied and stored as long ago.
	Events int
	// More says the batch was full: call again for the next.
	More bool
}

// Prune deletes up to limit (0 is 50) of the texts stored longer ago than
// TexterConfig.Retention, oldest first, keeping any still queued, and as many of the
// provider's events, keeping any not yet applied. Suppressions stay. The application runs
// it on a schedule.
func (t *Texter) Prune(ctx context.Context, limit int) (PrunedTexts, error) {
	limit, err := batchSize(limit)
	if err != nil || t.retention < 0 {
		return PrunedTexts{}, err
	}
	texts, err := t.queries.PruneSMS(ctx, t.conn(), dbsqlc.PruneSMSParams{
		Retention: t.retention, Max: int32(limit), Now: t.clock(), //nolint:gosec // at most maxListLimit
	})
	if err != nil {
		return PrunedTexts{}, err
	}
	events, err := t.queries.PruneSMSEvents(ctx, t.conn(), dbsqlc.PruneSMSEventsParams{
		Retention: t.retention, Max: int32(limit), Now: t.clock(), //nolint:gosec // at most maxListLimit
	})
	if err != nil {
		return PrunedTexts{}, err
	}
	return PrunedTexts{Messages: int(texts), Events: int(events), More: int(texts) == limit || int(events) == limit}, nil
}
