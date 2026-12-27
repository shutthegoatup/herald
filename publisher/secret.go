package publisher

import (
	"context"
	"errors"
	"fmt"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/dbsqlc"
	"github.com/shutthegoatup/herald/internal/store"
	"github.com/shutthegoatup/herald/webhooks"
)

func (c *Client) newSecret(ctx context.Context, owner SecretOwner) (secret, sealed string, err error) {
	secret = webhooks.NewSecret()
	sealed, err = c.sealer.Seal(ctx, owner, secret)
	if err != nil {
		return "", "", fmt.Errorf("herald: sealing a secret: %w", err)
	}
	return secret, sealed, nil
}

// RotateSecret gives the endpoint a new signing secret and returns it. The one it
// replaces keeps signing for Config.RotationOverlap, so the receiver can switch without
// missing a webhook. At most three secrets sign at once; rotating more often than that
// within the overlap retires the oldest early.
func (c *Client) RotateSecret(ctx context.Context, tenant herald.Tenant, id EndpointID) (string, error) {
	if !store.ValidTenant(tenant) {
		return "", herald.ErrNotFound
	}
	secret, sealed, err := c.newSecret(ctx, SecretOwner{Tenant: tenant, Endpoint: id})
	if err != nil {
		return "", err
	}
	err = c.db.InTx(ctx, func(tx pgx.Tx) error {
		_, err := c.queries.LockEndpoint(ctx, c.db.On(tx), dbsqlc.LockEndpointParams{ID: uuid.UUID(id), Tenant: string(tenant)})
		if errors.Is(err, pgx.ErrNoRows) {
			return herald.ErrNotFound
		}
		if err != nil {
			return err
		}
		if err := c.queries.RetireCurrentSecret(ctx, c.db.On(tx), dbsqlc.RetireCurrentSecretParams{
			EndpointID: uuid.UUID(id), Overlap: c.overlap, Now: c.db.Clock(),
		}); err != nil {
			return err
		}
		if err := c.queries.InsertSecret(ctx, c.db.On(tx), dbsqlc.InsertSecretParams{
			ID: uuid.NewV7(), EndpointID: uuid.UUID(id), Sealed: sealed, Now: c.db.Clock(),
		}); err != nil {
			return err
		}
		return c.queries.PruneSecrets(ctx, c.db.On(tx), dbsqlc.PruneSecretsParams{
			EndpointID: uuid.UUID(id), Keep: maxLiveSecrets, Now: c.db.Clock(),
		})
	})
	if err != nil {
		return "", err
	}
	return secret, nil
}

// liveSecrets returns the endpoint's unexpired secrets, opened, the current one first.
func (c *Client) liveSecrets(ctx context.Context, db dbsqlc.DBTX, owner SecretOwner) ([]string, error) {
	sealed, err := c.queries.LiveSecrets(ctx, db, dbsqlc.LiveSecretsParams{EndpointID: uuid.UUID(owner.Endpoint), Now: c.db.Clock()})
	if err != nil {
		return nil, err
	}
	secrets := make([]string, len(sealed))
	for i, s := range sealed {
		if secrets[i], err = c.sealer.Open(ctx, owner, s); err != nil {
			return nil, fmt.Errorf("herald: opening a secret: %w", err)
		}
	}
	return secrets, nil
}
