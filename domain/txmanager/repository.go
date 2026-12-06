// Package txmanager lets services group repository calls into one DB
// transaction without importing pgx. Same idea as credora's txmanager.
package txmanager

import "context"

type TxManager interface {
	// WithinTx runs fn in a transaction. Repositories pick the active tx out
	// of ctx. Commit if fn returns nil, roll back otherwise.
	WithinTx(ctx context.Context, fn func(ctx context.Context) error) error
}
