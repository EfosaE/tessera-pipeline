package infrastructure

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/EfosaE/tessera-pipeline/domain/txmanager"
	"github.com/EfosaE/tessera-pipeline/internal/db/sqlc"
)

// Ensure PgTxManager satisfies the domain transaction contract.
var _ txmanager.TxManager = (*PgTxManager)(nil)

// txContextKey is private so packages cannot collide with this context value.
type txContextKey struct{}

// rollbackTimeout bounds cleanup if the request context has already expired.
const rollbackTimeout = 5 * time.Second

// PgTxManager owns the pool used to begin transactions.
type PgTxManager struct{ pool *pgxpool.Pool }

func queriesFor(ctx context.Context, pool *pgxpool.Pool) *sqlc.Queries {
	queries := sqlc.New(pool)
	if tx, ok := TxFromContext(ctx); ok {
		return queries.WithTx(tx)
	}
	return queries
}

// NewPgTxManager binds the manager to the application's database pool.
func NewPgTxManager(pool *pgxpool.Pool) *PgTxManager { return &PgTxManager{pool: pool} }

// TxFromContext returns the active pgx transaction, if WithinTx placed one there.
// Repository adapters can use it to run queries in the service's transaction.
func TxFromContext(ctx context.Context) (pgx.Tx, bool) {
	tx, ok := ctx.Value(txContextKey{}).(pgx.Tx) // Read only values installed with this package's private key.
	return tx, ok
}

// WithinTx runs fn on one transaction, commits on success, and rolls back on error.
func (m *PgTxManager) WithinTx(ctx context.Context, fn func(ctx context.Context) error) (err error) {
	if fn == nil { // Reject a missing callback instead of panicking below.
		return errors.New("transaction callback is nil")
	}

	if _, ok := TxFromContext(ctx); ok { // Join an existing transaction rather than starting an independent nested one.
		return fn(ctx)
	}

	tx, err := m.pool.Begin(ctx) // Acquire a connection and begin the database transaction.
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}

	txCtx := context.WithValue(ctx, txContextKey{}, tx) // Pass the transaction to repositories without exposing pgx in domain code.
	finished := false                                   // Tracks whether commit or rollback completed explicitly.
	defer func() {                                      // Ensure callback panics and early returns do not leave the transaction open.
		if finished {
			return
		}
		rbCtx, cancel := rollbackContext(ctx) // Rollback must still run after request cancellation.
		defer cancel()
		if rbErr := tx.Rollback(rbCtx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			err = errors.Join(err, fmt.Errorf("rollback transaction: %w", rbErr)) // Preserve cleanup errors alongside the primary error.
		}
	}()

	if err = fn(txCtx); err != nil { // Any service/repository error makes the entire unit of work fail.
		rbCtx, cancel := rollbackContext(ctx) // Use an uncanceled, bounded context for rollback.
		defer cancel()
		if rbErr := tx.Rollback(rbCtx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			err = errors.Join(fmt.Errorf("transaction callback: %w", err), fmt.Errorf("rollback transaction: %w", rbErr))
		} else {
			err = fmt.Errorf("transaction callback: %w", err)
		}
		finished = true // The deferred cleanup must not attempt a second rollback.
		return err
	}

	if err = tx.Commit(ctx); err != nil { // Persist all callback writes atomically; the deferred cleanup handles a failed commit.
		return fmt.Errorf("commit transaction: %w", err)
	}

	finished = true // A committed transaction no longer needs deferred cleanup.
	return nil
}

// rollbackContext keeps cleanup independent of request cancellation but bounded.
func rollbackContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
}
