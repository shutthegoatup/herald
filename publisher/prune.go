package publisher

import (
	"context"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/store"
)

// Pruned is what a batch of Prune deleted.
type Pruned struct {
	// Messages counts the messages deleted, each with its deliveries and attempts.
	Messages int
	// More says the batch was full and some of it deleted: call again for the next. A batch
	// whose messages are all in use elsewhere says no more, so a loop on it doesn't spin,
	// though older messages may remain: the next scheduled call tries them again.
	More bool
}

// Prune deletes up to limit (0 is 50) of the messages published longer ago than
// Config.Retention, oldest first, with their deliveries and attempts, keeping any with a
// delivery still queued. The application runs it on a schedule. A message being sent
// again or replayed as Prune runs is kept, and pruned by a later call once it has ended.
func (c *Client) Prune(ctx context.Context, limit int) (Pruned, error) {
	limit, err := store.BatchSize(limit)
	if err != nil || c.retention < 0 {
		return Pruned{}, err
	}
	var out Pruned
	err = c.db.InTx(ctx, func(tx pgx.Tx) error {
		q := c.db.On(tx)
		ids, err := c.queries.PruneCandidates(ctx, q, dbsqlc.PruneCandidatesParams{
			Retention: c.retention, Max: int32(limit), Now: c.db.Clock(), //nolint:gosec // store.BatchSize bounds it
		})
		if err != nil || len(ids) == 0 {
			return err
		}
		// Every lock skips what others hold, so Prune waits on no one and the order can't
		// deadlock. Messages first, so Prunes running at once divide the work by message.
		held, err := c.queries.LockMessages(ctx, q, ids)
		if err != nil || len(held) == 0 {
			return err
		}
		locked, err := c.queries.LockDeliveriesOfMessages(ctx, q, held)
		if err != nil {
			return err
		}
		// A fresh snapshot: a delivery queued or inserted since the candidates were read
		// keeps its message.
		n, err := c.queries.DeleteMessages(ctx, q, dbsqlc.DeleteMessagesParams{Ids: held, Locked: nonNilIDs(locked)})
		out.Messages = int(n)
		out.More = n > 0 && len(ids) == limit
		return err
	})
	return out, err
}

// nonNilIDs is ids, or empty rather than nil: pgx sends a nil slice as NULL, and
// NOT x = ANY(NULL) is never true.
func nonNilIDs(ids []uuid.UUID) []uuid.UUID {
	if ids == nil {
		return []uuid.UUID{}
	}
	return ids
}
