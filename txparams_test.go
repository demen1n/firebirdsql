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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTxParamsTPB(t *testing.T) {
	tests := []struct {
		name string
		p    TxParams
		want []byte
	}{
		{"default", TxParams{}, []byte{
			isc_tpb_version3, isc_tpb_write, isc_tpb_wait, isc_tpb_read_committed, isc_tpb_rec_version,
		}},
		{"read only nowait snapshot", TxParams{Isolation: TxSnapshot, ReadOnly: true, NoWait: true}, []byte{
			isc_tpb_version3, isc_tpb_read, isc_tpb_nowait, isc_tpb_concurrency,
		}},
		{"lock timeout rounds up", TxParams{Isolation: TxSnapshotTableStability, LockTimeout: 1500 * time.Millisecond}, []byte{
			isc_tpb_version3, isc_tpb_write, isc_tpb_wait, isc_tpb_lock_timeout, 4, 2, 0, 0, 0, isc_tpb_consistency,
		}},
		{"nowait drops the timeout", TxParams{NoWait: true, LockTimeout: time.Second, Isolation: TxReadCommittedNoRecVersion}, []byte{
			isc_tpb_version3, isc_tpb_write, isc_tpb_nowait, isc_tpb_read_committed, isc_tpb_no_rec_version,
		}},
		{"read consistency", TxParams{Isolation: TxReadCommittedReadConsistency}, []byte{
			isc_tpb_version3, isc_tpb_write, isc_tpb_wait, isc_tpb_read_committed, isc_tpb_read_consistency,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.p.TPB()
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}

	_, err := TxParams{Isolation: 99}.TPB()
	assert.ErrorIs(t, err, errTxParams)
	_, err = TxParams{LockTimeout: -time.Second}.TPB()
	assert.ErrorIs(t, err, errTxParams)
}

func TestTxParamsLive(t *testing.T) {
	_, dsn, err := CreateTestDatabase("test_txparams_")
	require.NoError(t, err)
	db, err := sql.Open("firebirdsql", dsn)
	require.NoError(t, err)
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, err = db.ExecContext(ctx, "create table txp (id integer not null primary key, v integer)")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "insert into txp values (1, 0)")
	require.NoError(t, err)

	begin := func(p TxParams) *sql.Tx {
		t.Helper()
		tx, err := db.BeginTx(WithTxParams(ctx, p), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		return tx
	}
	value := func(tx *sql.Tx) int {
		t.Helper()
		var v int
		require.NoError(t, tx.QueryRowContext(ctx, "select v from txp where id = 1").Scan(&v))
		return v
	}

	t.Run("snapshot does not see a later commit", func(t *testing.T) {
		snap := begin(TxParams{Isolation: TxSnapshot})
		rc := begin(TxParams{})
		assert.Equal(t, 0, value(snap))
		_, err := db.ExecContext(ctx, "update txp set v = 5 where id = 1")
		require.NoError(t, err)
		assert.Equal(t, 0, value(snap))
		assert.Equal(t, 5, value(rc))
		require.NoError(t, snap.Rollback())
		require.NoError(t, rc.Rollback())
	})

	t.Run("read only", func(t *testing.T) {
		ro := begin(TxParams{ReadOnly: true})
		_, err := ro.ExecContext(ctx, "update txp set v = 6 where id = 1")
		assert.Error(t, err)
	})

	t.Run("nowait and lock timeout", func(t *testing.T) {
		holder := begin(TxParams{})
		_, err := holder.ExecContext(ctx, "update txp set v = 7 where id = 1")
		require.NoError(t, err)

		nowait := begin(TxParams{NoWait: true})
		start := time.Now()
		_, err = nowait.ExecContext(ctx, "update txp set v = 8 where id = 1")
		require.Error(t, err)
		assert.Less(t, time.Since(start), 500*time.Millisecond)

		// Firebird 2.5 checks lock timeouts once a second, so a wait of T
		// seconds ends between T-1 and T: ask for 2 and expect at least 1.
		timeout := begin(TxParams{LockTimeout: 2 * time.Second})
		start = time.Now()
		_, err = timeout.ExecContext(ctx, "update txp set v = 9 where id = 1")
		require.Error(t, err)
		assert.GreaterOrEqual(t, time.Since(start), time.Second)
		assert.Less(t, time.Since(start), 5*time.Second)
	})

	t.Run("read consistency", func(t *testing.T) {
		var major int
		require.NoError(t, db.QueryRowContext(ctx,
			"select cast(substring(rdb$get_context('SYSTEM', 'ENGINE_VERSION') from 1 for 1) as integer) from rdb$database").Scan(&major))
		if major < 4 {
			t.Skip("READ CONSISTENCY needs Firebird 4")
		}
		tx := begin(TxParams{Isolation: TxReadCommittedReadConsistency})
		value(tx)
	})

	t.Run("sql options without params still work", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
	})
}
