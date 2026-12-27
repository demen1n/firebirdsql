package firebirdsql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"
	"time"
)

const slowCount = "SELECT count(*) FROM rdb$fields a, rdb$fields b, rdb$fields c, rdb$fields d"

func openKeep(t *testing.T, prefix string) (*sql.DB, int) {
	t.Helper()
	setup, dsn, _ := createTestDatabaseWithDDL(t, prefix, "CREATE TABLE K (id integer)")
	major := engineMajorVersion(setup)
	db, err := sql.Open("firebirdsql", dsn+"?cancel_keep_conn=true")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	return db, major
}

// A canceled statement leaves the transaction and its changes, whichever call
// was waiting for the server.
func TestLiveCancelKeepsTransaction(t *testing.T) {
	db, major := openKeep(t, "cancelkeep")
	if major < 3 {
		t.Skip("requires Firebird 3.0+")
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec("INSERT INTO K VALUES (1)"); err != nil {
		t.Fatal(err)
	}

	query := func(ctx context.Context, q string) error {
		rows, err := tx.QueryContext(ctx, q)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
		}
		return rows.Err()
	}
	calls := map[string]func(ctx context.Context) error{
		"exec": func(ctx context.Context) error {
			_, err := tx.ExecContext(ctx, "INSERT INTO K "+slowCount)
			return err
		},
		"query": func(ctx context.Context) error { return query(ctx, slowCount) },
		"fetch": func(ctx context.Context) error {
			return query(ctx, "SELECT a.rdb$field_name FROM rdb$fields a, rdb$fields b, rdb$fields c")
		},
		"returning": func(ctx context.Context) error {
			return query(ctx, "INSERT INTO K (id) VALUES (("+slowCount+")) RETURNING id")
		},
	}
	for name, call := range calls {
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(300*time.Millisecond, cancel)
		err := call(ctx)
		cancel()
		var fe *FbError
		if !errors.Is(err, context.Canceled) && !(errors.As(err, &fe) && fe.GDSCodes[0] == ISCCancelled) {
			t.Fatalf("%s: got %v, want a cancel", name, err)
		}
		var n int
		if err := tx.QueryRow("SELECT count(*) FROM K").Scan(&n); err != nil || n != 1 {
			t.Fatalf("%s: %d rows, %v; want the 1 row of the transaction", name, n, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// A cancel that meets the end of a statement must neither break the connection
// nor stop the statement after it.
func TestLiveCancelLate(t *testing.T) {
	db, major := openKeep(t, "cancellate")
	if major < 3 {
		t.Skip("requires Firebird 3.0+")
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	done := 0
	var last error
	ins, err := tx.Prepare("INSERT INTO K VALUES (?)")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 500; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		stop := time.AfterFunc(time.Duration(i)*time.Microsecond, cancel)
		_, err := ins.ExecContext(ctx, i)
		last = err
		if err == nil {
			done++
		} else {
			var fe *FbError
			if !errors.Is(err, context.Canceled) && !errors.As(err, &fe) {
				t.Fatalf("%d: %v", i, err)
			}
		}
		stop.Stop()
		cancel()
		var n int
		if err := tx.QueryRow("SELECT count(*) FROM K a LEFT JOIN rdb$fields b ON a.id < 0").Scan(&n); err != nil {
			t.Fatalf("%d: the next statement: %v", i, err)
		} else if n != done {
			t.Fatalf("%d: %d rows, want %d: the outcome must be told as it was (%v)", i, n, done, last)
		}
	}
	t.Logf("%d of 500 done", done)
}

// Without the option a cancel still discards the connection.
func TestLiveCancelDropsByDefault(t *testing.T) {
	db, _, _ := createTestDatabaseWithDDL(t, "canceldefault", "CREATE TABLE K (id integer)")
	if engineMajorVersion(db) < 3 {
		t.Skip("requires Firebird 3.0+")
	}
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel)
	defer cancel()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "INSERT INTO K "+slowCount); !errors.Is(err, driver.ErrBadConn) {
		t.Fatalf("got %v, want driver.ErrBadConn", err)
	}
}
