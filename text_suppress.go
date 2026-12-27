package herald

import (
	"context"
	"errors"
	"time"

	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/sms"
)

// TextSuppressionReason says why a number is suppressed.
type TextSuppressionReason string

const (
	// TextSuppressedOptedOut is a number whose owner opted out, as by texting STOP. Only
	// their opt-in clears it: a provider keeps its own opt-out, which no API lifts, so one
	// herald cleared would only be refused again. An opt-in herald missed needs their next.
	TextSuppressedOptedOut TextSuppressionReason = "opted_out"
	// TextSuppressedUndeliverable is a number that can't take texts.
	TextSuppressedUndeliverable TextSuppressionReason = "undeliverable"
	// TextSuppressedSuspectNumber is a number three texts to were suspect within a week,
	// with none delivered since; a delivery clears it.
	TextSuppressedSuspectNumber TextSuppressionReason = "suspect_number"
	// TextSuppressedManual is a number the application suppressed.
	TextSuppressedManual TextSuppressionReason = "manual"
)

// TextSuppression is a reason no text is sent to a number, whichever tenant sends it. A
// number is suppressed once for each reason, and is sent to again only once each is
// cleared.
type TextSuppression struct {
	Number string
	Reason TextSuppressionReason
	// Message is the text that suppressed it, if one did.
	Message   TextID
	Detail    string
	CreatedAt time.Time
}

// ErrInvalidNumber is a number that isn't in E.164 form.
var ErrInvalidNumber = errors.New("herald: the number isn't in E.164 form, such as +447700900123")

// ErrOptedOut is a suppression for an opt-out, which Unsuppress doesn't clear.
var ErrOptedOut = errors.New("herald: the number's owner opted out of texts from here")

// Suppress stops every text to the number, as the application decides. A number suppressed
// by hand already keeps its first detail.
func (t *Texter) Suppress(ctx context.Context, number, detail string) error {
	if !sms.ValidNumber(number) {
		return ErrInvalidNumber
	}
	_, err := t.queries.SuppressSMSNumber(ctx, t.conn(), dbsqlc.SuppressSMSNumberParams{
		Number: number, Reason: dbsqlc.SmsSuppressionReasonManual, Detail: detail, Now: t.clock(),
	})
	return err
}

// Unsuppress clears every suppression of the number, so texts to it are sent again. It
// returns ErrNotFound if it wasn't suppressed, and ErrOptedOut, clearing nothing, if its
// owner opted out: only their opt-in clears that, as the provider, which keeps its own
// opt-out and won't send to the number, lifts it on nothing else.
func (t *Texter) Unsuppress(ctx context.Context, number string) error {
	if !sms.ValidNumber(number) {
		return ErrInvalidNumber
	}
	row, err := t.queries.UnsuppressSMSNumber(ctx, t.conn(), number)
	switch {
	case err != nil:
		return err
	case row.OptedOut:
		return ErrOptedOut
	case !row.Cleared:
		return ErrNotFound
	}
	return nil
}

// Suppressions returns the number's suppressions, oldest first: none if texts to it are
// sent.
func (t *Texter) Suppressions(ctx context.Context, number string) ([]TextSuppression, error) {
	if !sms.ValidNumber(number) {
		return nil, ErrInvalidNumber
	}
	rows, err := t.queries.SMSSuppressions(ctx, t.conn(), number)
	if err != nil {
		return nil, err
	}
	ss := make([]TextSuppression, 0, len(rows))
	for _, row := range rows {
		s := TextSuppression{Number: row.Number, Reason: TextSuppressionReason(row.Reason), Detail: row.Detail, CreatedAt: row.CreatedAt}
		if row.SmsID != nil {
			s.Message = TextID(*row.SmsID)
		}
		ss = append(ss, s)
	}
	return ss, nil
}
