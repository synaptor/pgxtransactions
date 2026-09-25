package pgxtransactions

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PgxIface is an interface for pgxpool.Pool to allow mocking in tests.
type PgxIface interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

var _ PgxIface = (*pgxpool.Pool)(nil)

var ErrConflict = errors.New("conflict")

// TransactionOptions configures a transaction.
type TransactionOptions struct {
	// Preparer (optional field) is called outside of the transaction to load data from the database.
	Preparer func() error

	// Updater (required field) is called inside the transaction to update data in the database.
	// If the updater returns ErrConflict, the transaction will be retried.
	Updater func(tx pgx.Tx) error

	// IsRetryable (optional field) is called to determine if an error returned by Preparer or Updater is retryable.
	// If not provided, all errors are considered non-retryable.
	IsRetryable func(err error) bool

	// RetryUniqueViolations defines how unique-violation errors are handled.
	RetryUniqueViolations bool

	// MaxRetries defines the maximum number of retries (if > 0).
	MaxRetries int
}

func isRetryable(err error, opt TransactionOptions) bool {
	if errors.Is(err, ErrConflict) {
		return true
	}
	var pgerr *pgconn.PgError
	if errors.As(err, &pgerr) {
		switch pgerr.Code {
		case pgerrcode.UniqueViolation:
			return opt.RetryUniqueViolations
		case pgerrcode.DeadlockDetected:
			return true
		}
	}
	if opt.IsRetryable != nil {
		return opt.IsRetryable(err)
	}
	return false
}

// Transaction executes a database transaction automatically retrying all retryable errors.
func Transaction(ctx context.Context, pool PgxIface, opt TransactionOptions) error {
	if opt.Updater == nil {
		return errors.New("pgxtransactions: Updater is required")
	}
	attempt := 0
	backoffDelay := 10 * time.Millisecond
	maxDelay := 3 * time.Second
	maxRetries := opt.MaxRetries
	if maxRetries <= 0 {
		maxRetries = 10
	}
	var lastError error
	for {
		attempt++
		switch {
		case attempt <= maxRetries*3/10:
			// First 30% of attempts without delay.
		case attempt <= maxRetries:
			// Subsequent attempts with an exponential backoff.
			time.Sleep(backoffDelay)
			backoffDelay = min(time.Duration(float64(backoffDelay)*2*(rand.Float64()+0.5)), maxDelay)
		default:
			// Give up.
			return fmt.Errorf("%w; maximum retry attempts reached", lastError)
		}

		// Handle cancelled context.
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// Prepare the update (outside of the transaction).
		if opt.Preparer != nil {
			if err := opt.Preparer(); err != nil {
				if isRetryable(err, opt) {
					if attempt >= 3 {
						slog.Warn("Transaction prepare failed, retrying", "error", err, "attempt", attempt)
					}
					lastError = err
					continue
				}
				return err
			}
		}

		// Perform the transaction.
		tx, err := pool.Begin(ctx)
		if err != nil {
			return err
		}
		if err := opt.Updater(tx); err != nil {
			tx.Rollback(ctx)
			if isRetryable(err, opt) {
				if attempt >= 3 {
					slog.Warn("Transaction failed at the update stage, retrying", "error", err, "attempt", attempt)
				}
				lastError = err
				continue
			}
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			if isRetryable(err, opt) {
				if attempt >= 3 {
					slog.Warn("Transaction failed at the commit stage, retrying", "error", err, "attempt", attempt)
				}
				lastError = err
				continue
			}
			return err
		}
		return nil
	}
}
