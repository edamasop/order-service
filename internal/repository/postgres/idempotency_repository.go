package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"order-service/internal/idempotency"
)

type IdempotencyRepository struct {
	db *pgxpool.Pool
}

func NewIdempotencyRepository(db *pgxpool.Pool) *IdempotencyRepository {
	return &IdempotencyRepository{db: db}
}

// Execute serializes requests with the same customer/key pair and commits the
// business write and cached response together. A retry cannot create a second
// order even when the first request is still in flight.
func (r *IdempotencyRepository) Execute(
	ctx context.Context,
	ownerID int64,
	key, method, path, requestHash string,
	action func(context.Context) (int, []byte, error),
) (int, []byte, bool, error) {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return 0, nil, false, err
	}
	defer tx.Rollback(ctx)

	lockKey := fmt.Sprintf("%d:%s", ownerID, key)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, lockKey); err != nil {
		return 0, nil, false, err
	}

	var status int
	var storedHash string
	var response []byte
	err = tx.QueryRow(ctx, `SELECT status, request_hash, response FROM idempotency_keys WHERE owner_id = $1 AND key = $2`, ownerID, key).Scan(&status, &storedHash, &response)
	if err == nil {
		if storedHash != "" && storedHash != requestHash {
			return 0, nil, false, idempotency.ErrKeyConflict
		}
		if err := tx.Commit(ctx); err != nil {
			return 0, nil, false, err
		}
		return status, response, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, nil, false, err
	}

	txCtx := context.WithValue(ctx, txKey{}, tx)
	status, response, err = action(txCtx)
	if err != nil {
		return 0, nil, false, err
	}
	if _, err := tx.Exec(txCtx, `INSERT INTO idempotency_keys (owner_id, key, method, path, request_hash, status, response) VALUES ($1, $2, $3, $4, $5, $6, $7)`, ownerID, key, method, path, requestHash, status, response); err != nil {
		return 0, nil, false, err
	}
	if err := tx.Commit(txCtx); err != nil {
		return 0, nil, false, err
	}
	return status, response, false, nil
}
