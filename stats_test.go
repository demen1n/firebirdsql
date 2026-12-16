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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecodeStats(t *testing.T) {
	item := func(code byte, data ...byte) []byte {
		return append([]byte{code, byte(len(data)), byte(len(data) >> 8)}, data...)
	}
	var buf []byte
	buf = append(buf, item(isc_info_reads, 7, 0, 0, 0)...)
	buf = append(buf, item(isc_info_fetches, 0, 0, 0, 0, 1, 0, 0, 0)...) // 2^32, 8 bytes
	buf = append(buf, item(isc_info_read_seq_count, 130, 0, 10, 0, 0, 0, 131, 0, 1, 0, 0, 0)...)
	buf = append(buf, item(isc_info_update_count, 130, 0, 2, 0, 0, 0)...)
	buf = append(buf, item(isc_info_backout_count, 130, 0, 3, 0, 0, 0)...)
	buf = append(buf, item(isc_info_purge_count, 130, 0, 4, 0, 0, 0)...)
	buf = append(buf, item(isc_info_expunge_count, 131, 0, 5, 0, 0, 0)...)
	buf = append(buf, isc_info_end)

	s, truncated, err := decodeStats(buf)
	require.NoError(t, err)
	assert.False(t, truncated)
	assert.Equal(t, DatabaseStats{
		Reads:   7,
		Fetches: 1 << 32,
		Tables: map[int]TableStats{
			130: {SeqReads: 10, Updates: 2, Backouts: 3, Purges: 4},
			131: {SeqReads: 1, Expunges: 5},
		},
	}, s)
	assert.Equal(t, TableStats{SeqReads: 11, Updates: 2, Backouts: 3, Purges: 4, Expunges: 5}, s.Total())

	_, truncated, err = decodeStats(append(item(isc_info_reads, 1, 0, 0, 0), isc_info_truncated))
	require.NoError(t, err)
	assert.True(t, truncated)

	_, _, err = decodeStats(item(isc_info_read_idx_count, 1, 0, 2))
	assert.ErrorIs(t, err, errStatsResponse)
	_, _, err = decodeStats([]byte{isc_info_reads, 9, 0, 1})
	assert.ErrorIs(t, err, errStatsResponse)
}

func TestStatsSub(t *testing.T) {
	before := DatabaseStats{Fetches: 10, Tables: map[int]TableStats{1: {SeqReads: 5}, 2: {IdxReads: 3}}}
	after := DatabaseStats{Fetches: 25, Tables: map[int]TableStats{1: {SeqReads: 5}, 2: {IdxReads: 4}, 3: {Inserts: 1}}}
	assert.Equal(t, DatabaseStats{Fetches: 15, Tables: map[int]TableStats{2: {IdxReads: 1}, 3: {Inserts: 1}}},
		after.Sub(before))
}

func connStats(t *testing.T, conn *sql.Conn) DatabaseStats {
	t.Helper()
	var s DatabaseStats
	err := conn.Raw(func(dc any) error {
		x, ok := dc.(interface {
			DatabaseStats(ctx context.Context) (DatabaseStats, error)
		})
		if !ok {
			return errors.New("no DatabaseStats")
		}
		var err error
		s, err = x.DatabaseStats(context.Background())
		return err
	})
	require.NoError(t, err)
	return s
}

func TestDatabaseStatsLive(t *testing.T) {
	_, dsn, err := CreateTestDatabase("test_stats_")
	require.NoError(t, err)
	db, err := sql.Open("firebirdsql", dsn)
	require.NoError(t, err)
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, err = db.ExecContext(ctx, "create table st (id integer not null primary key, v integer)")
	require.NoError(t, err)
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	var rel int
	require.NoError(t, conn.QueryRowContext(ctx,
		"select rdb$relation_id from rdb$relations where rdb$relation_name = 'ST'").Scan(&rel))

	work := func(query string) DatabaseStats {
		t.Helper()
		before := connStats(t, conn)
		rows, err := conn.QueryContext(ctx, query)
		require.NoError(t, err)
		for rows.Next() {
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		return connStats(t, conn).Sub(before)
	}

	d := work("insert into st select first 20 rdb$relation_id, 0 from rdb$relations")
	assert.Equal(t, int64(20), d.Tables[rel].Inserts)
	assert.Positive(t, d.Fetches)

	d = work("select * from st")
	assert.Equal(t, TableStats{SeqReads: 20}, d.Tables[rel])

	d = work("select * from st where id = 3")
	assert.Equal(t, TableStats{IdxReads: 1}, d.Tables[rel])

	d = work("update st set v = 1 where id < 5")
	assert.Equal(t, int64(5), d.Tables[rel].Updates)
	assert.Equal(t, int64(5), d.Tables[rel].IdxReads)

	d = work("delete from st where v = 0")
	assert.Equal(t, int64(15), d.Tables[rel].Deletes)
	assert.Equal(t, int64(20), d.Tables[rel].SeqReads)
}

// TestGCStatsLive uses explicit transactions only: the autocommit one stays
// open (COMMIT RETAINING), and the server keeps what it may still see.
func TestGCStatsLive(t *testing.T) {
	_, dsn, err := CreateTestDatabase("test_gcstats_")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	setup, err := sql.Open("firebirdsql", dsn)
	require.NoError(t, err)
	defer setup.Close()
	_, err = setup.ExecContext(ctx, "create table st (id integer not null primary key, v integer)")
	require.NoError(t, err)
	var rel int
	require.NoError(t, setup.QueryRowContext(ctx,
		"select rdb$relation_id from rdb$relations where rdb$relation_name = 'ST'").Scan(&rel))
	require.NoError(t, setup.Close())

	db, err := sql.Open("firebirdsql", dsn)
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	work := func(step func(tx *sql.Tx) error) TableStats {
		t.Helper()
		before := connStats(t, conn)
		tx, err := conn.BeginTx(ctx, nil)
		require.NoError(t, err)
		require.NoError(t, step(tx))
		require.NoError(t, tx.Commit())
		return connStats(t, conn).Sub(before).Tables[rel]
	}
	exec := func(query string) func(tx *sql.Tx) error {
		return func(tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, query)
			return err
		}
	}
	count := func(tx *sql.Tx) error {
		var n int
		return tx.QueryRowContext(ctx, "select count(*) from st").Scan(&n)
	}

	// A failed statement takes back the records it has inserted.
	d := work(func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "insert into st select 1, 0 from rdb$database union all select 1, 1 from rdb$database")
		assert.Error(t, err, "the key is not unique")
		return nil
	})
	assert.Positive(t, d.Backouts)

	// With the default GCPolicy of SuperServer the garbage collector thread
	// does this work, uncounted here: old versions in every server version,
	// deleted records before Firebird 4. Classic leaves both to the reader.
	work(exec("insert into st select first 20 rdb$relation_id, 0 from rdb$relations"))
	work(exec("update st set v = 1"))
	d = work(count)
	t.Logf("purges after an update: %d", d.Purges)
	assert.Contains(t, []int64{0, 20}, d.Purges)
	work(exec("delete from st"))
	d = work(count)
	t.Logf("expunges after a delete: %d", d.Expunges)
	if get_firebird_major_version(t) >= 4 {
		assert.Equal(t, int64(20), d.Expunges)
	} else {
		assert.Contains(t, []int64{0, 20}, d.Expunges)
	}
}
