/*******************************************************************************
The MIT License (MIT)

Copyright (c) 2013-2026 Hajime Nakagami

Permission is hereby granted, free of charge, to any person obtaining a copy of
this software and associated documentation files (the "Software"), to deal in
the Software without restriction, including without limitation the rights to
use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
the Software, and to permit persons to whom the Software is furnished to do so,
subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
*******************************************************************************/

package firebirdsql

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func dropDatabase(ctx context.Context, conn *sql.Conn) error {
	return conn.Raw(func(dc any) error {
		d, ok := dc.(interface {
			DropDatabase(ctx context.Context) error
		})
		if !ok {
			return errors.New("DropDatabase not available")
		}
		return d.DropDatabase(ctx)
	})
}

func TestDropDatabase(t *testing.T) {
	ctx := context.Background()
	dsn := GetTestDSN("test_drop_database_")
	created, err := sql.Open("firebirdsql_createdb", dsn)
	require.NoError(t, err)
	_, err = created.Exec("CREATE TABLE T (A INTEGER)")
	require.NoError(t, err)

	db, err := sql.Open("firebirdsql", dsn)
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	var n int
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM T").Scan(&n))

	// Another attachment keeps the database; this connection stays usable.
	require.Error(t, dropDatabase(ctx, conn))
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM T").Scan(&n))

	require.NoError(t, created.Close())
	require.NoError(t, dropDatabase(ctx, conn))
	assert.Error(t, conn.PingContext(ctx), "the attachment is gone")
	_ = conn.Close()
	assert.Error(t, db.PingContext(ctx), "the database is gone")
}

// TestDropDatabaseInTx: an open transaction does not keep the database.
func TestDropDatabaseInTx(t *testing.T) {
	ctx := context.Background()
	dsn := GetTestDSN("test_drop_database_tx_")
	created, err := sql.Open("firebirdsql_createdb", dsn)
	require.NoError(t, err)
	require.NoError(t, created.Ping())
	require.NoError(t, created.Close())

	db, err := sql.Open("firebirdsql", dsn)
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, dropDatabase(ctx, conn))
	_ = tx.Rollback() // conn.Close waits for the sql.Tx to end
	assert.Error(t, db.PingContext(ctx), "the database is gone")
}
