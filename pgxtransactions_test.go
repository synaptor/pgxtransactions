package pgxtransactions

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pashagolub/pgxmock/v4"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

var (
	errRetryable    = errors.New("retryable error")
	errNonRetryable = errors.New("non-retryable error")
	errConflict     = errors.New("conflict error")
)

func isRetryableError(err error) bool {
	if errors.Is(err, errRetryable) || errors.Is(err, errConflict) {
		return true
	}
	return false
}

func TestTransactionPreparerRetries(t *testing.T) {
	ctx := t.Context()
	pool, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	attempt := 0
	if err := Transaction(ctx, pool, TransactionOptions{
		Preparer: func() error {
			attempt++
			if attempt < 3 {
				return errRetryable
			}
			return errNonRetryable
		},
		Updater: func(tx pgx.Tx) error {
			t.Error("updater call unexpected")
			return nil
		},
		IsRetryable: isRetryableError,
	}); !errors.Is(err, errNonRetryable) {
		t.Errorf("transaction returned %v, want a non-retryable error", err)
	}
}

func TestTransactionUpdaterRetries(t *testing.T) {
	ctx := t.Context()
	pool, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	pool.ExpectBegin()
	pool.ExpectRollback()
	pool.ExpectBegin()
	pool.ExpectRollback()
	pool.ExpectBegin()
	pool.ExpectRollback()
	attempt := 0
	if err := Transaction(ctx, pool, TransactionOptions{
		Updater: func(tx pgx.Tx) error {
			attempt++
			if attempt < 3 {
				return errRetryable
			}
			return errNonRetryable
		},
		IsRetryable: isRetryableError,
	}); !errors.Is(err, errNonRetryable) {
		t.Errorf("transaction returned %v, want a non-retryable error", err)
	}
}

func TestTransactionCommitRetries(t *testing.T) {
	ctx := t.Context()
	pool, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	pool.ExpectBegin()
	pool.ExpectCommit().WillReturnError(&pgconn.PgError{Code: pgerrcode.UniqueViolation, Message: "unique violation"})
	pool.ExpectBegin()
	pool.ExpectCommit().WillReturnError(&pgconn.PgError{Code: pgerrcode.DeadlockDetected, Message: "deadlock detected"})
	pool.ExpectBegin()
	pool.ExpectCommit()
	if err := Transaction(ctx, pool, TransactionOptions{
		Updater: func(tx pgx.Tx) error {
			return nil
		},
		RetryUniqueViolations: true,
		IsRetryable:           isRetryableError,
	}); err != nil {
		t.Errorf("transaction failed: %v", err)
	}
}

func TestOnRealPostgres(t *testing.T) {
	ctx := t.Context()
	pgContainer, err := postgres.Run(ctx,
		"postgres:17-alpine",
		postgres.WithInitScripts("testdata/init-db.sql"),
		postgres.WithDatabase("test-db"),
		postgres.WithUsername("postgres"),
		postgres.WithPassword("postgres"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := testcontainers.TerminateContainer(pgContainer); err != nil {
			t.Error(err)
		}
	})

	connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable", "pool_max_conns=50")
	if err != nil {
		t.Fatal(err)
	}

	pool, err := pgxpool.New(ctx, connStr)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	var wg sync.WaitGroup
	updates := 10
	for range updates {
		wg.Go(func() {
			var count1, count2 int
			if err := Transaction(ctx, pool, TransactionOptions{
				Preparer: func() error {
					if err := pool.QueryRow(ctx, "SELECT count FROM counters1 WHERE id = 'foo'").Scan(&count1); err != nil {
						if !errors.Is(err, pgx.ErrNoRows) {
							return err
						}
						count1 = 0
					}
					if err := pool.QueryRow(ctx, "SELECT count FROM counters2 WHERE id = 'foo'").Scan(&count2); err != nil {
						if !errors.Is(err, pgx.ErrNoRows) {
							return err
						}
						count2 = 0
					}
					return nil
				},
				Updater: func(tx pgx.Tx) error {
					updateCount := func(num int, count int) error {
						t.Logf("Updating counter%d from %d to %d", num, count, count+1)
						if count == 0 {
							_, err := tx.Exec(ctx, fmt.Sprintf("INSERT INTO counters%d (id, count) VALUES ('foo', 1)", num))
							return err
						}
						cmdTag, err := tx.Exec(ctx, fmt.Sprintf("UPDATE counters%d SET count = $1 WHERE id = 'foo' AND count = $2", num), count+1, count)
						if err != nil {
							return err
						}
						if cmdTag.RowsAffected() == 0 {
							return errConflict
						}
						return nil
					}

					// Simulate deadlocks by updating in different order.
					if rand.Intn(2) == 0 {
						if err := updateCount(1, count1); err != nil {
							return err
						}
						if err := updateCount(2, count2); err != nil {
							return err
						}
					} else {
						if err := updateCount(2, count2); err != nil {
							return err
						}
						if err := updateCount(1, count1); err != nil {
							return err
						}
					}
					return nil
				},
				RetryUniqueViolations: true,
				IsRetryable:           isRetryableError,
				MaxRetries:            1000,
			}); err != nil {
				t.Errorf("transaction failed: %v", err)
			}
		})
	}
	wg.Wait()

	var finalCount1 int
	if err := pool.QueryRow(ctx, "SELECT count FROM counters1 WHERE id = 'foo'").Scan(&finalCount1); err != nil {
		t.Fatal(err)
	}
	if finalCount1 != updates {
		t.Errorf("final counter1 is %d, want %d", finalCount1, updates)
	}

	var finalCount2 int
	if err := pool.QueryRow(ctx, "SELECT count FROM counters2 WHERE id = 'foo'").Scan(&finalCount2); err != nil {
		t.Fatal(err)
	}
	if finalCount2 != updates {
		t.Errorf("final counter2 is %d, want %d", finalCount2, updates)
	}
}
