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
	"errors"
)

// TableStats are record counters of one table.
type TableStats struct {
	SeqReads int64 // records read by a natural scan
	IdxReads int64 // records read through an index
	Inserts  int64
	Updates  int64
	Deletes  int64
	// Record versions removed while the attachment worked with the table. The
	// garbage collector thread of the server has counters of its own.
	Backouts int64 // versions undone by a rollback
	Purges   int64 // old versions of a record that no transaction needs
	Expunges int64 // deleted records removed with all their versions
}

func (t TableStats) add(o TableStats, sign int64) TableStats {
	return TableStats{
		SeqReads: t.SeqReads + sign*o.SeqReads,
		IdxReads: t.IdxReads + sign*o.IdxReads,
		Inserts:  t.Inserts + sign*o.Inserts,
		Updates:  t.Updates + sign*o.Updates,
		Deletes:  t.Deletes + sign*o.Deletes,
		Backouts: t.Backouts + sign*o.Backouts,
		Purges:   t.Purges + sign*o.Purges,
		Expunges: t.Expunges + sign*o.Expunges,
	}
}

// DatabaseStats are the counters of the attachment since it began, as isql
// SET STATS shows them: page reads, writes, fetches and marks, and record
// counters by table. The difference of two snapshots (Sub) is the work
// done in between, such as by one statement.
type DatabaseStats struct {
	Reads   int64 // pages read from disk
	Writes  int64 // pages written to disk
	Fetches int64 // pages fetched from the cache
	Marks   int64 // pages marked as changed
	// Tables holds the record counters of tables, by RDB$RELATION_ID. A
	// table without work is not listed.
	Tables map[int]TableStats
}

// Sub returns s minus prev, leaving out tables without a difference.
func (s DatabaseStats) Sub(prev DatabaseStats) DatabaseStats {
	out := DatabaseStats{
		Reads:   s.Reads - prev.Reads,
		Writes:  s.Writes - prev.Writes,
		Fetches: s.Fetches - prev.Fetches,
		Marks:   s.Marks - prev.Marks,
		Tables:  map[int]TableStats{},
	}
	for id, t := range s.Tables {
		if d := t.add(prev.Tables[id], -1); d != (TableStats{}) {
			out.Tables[id] = d
		}
	}
	return out
}

// Total sums the record counters of all tables.
func (s DatabaseStats) Total() TableStats {
	var sum TableStats
	for _, t := range s.Tables {
		sum = sum.add(t, 1)
	}
	return sum
}

var statsItems = []byte{
	isc_info_reads, isc_info_writes, isc_info_fetches, isc_info_marks,
	isc_info_read_seq_count, isc_info_read_idx_count,
	isc_info_insert_count, isc_info_update_count, isc_info_delete_count,
	isc_info_backout_count, isc_info_purge_count, isc_info_expunge_count,
	isc_info_end,
}

// statsBufferLimit caps the response buffer: the length of an info item is
// 16 bits.
const statsBufferLimit = 0xFFFF

var errStatsResponse = errors.New("firebirdsql: malformed database info response")

// ErrStatsTruncated is returned by DatabaseStats when the table counters do
// not fit in the 64 KB the server can return.
var ErrStatsTruncated = errors.New("firebirdsql: database stats are truncated")

// DatabaseStats returns the counters of the attachment in one round trip
// (op_info_database); no transaction is needed. Reach it through
// sql.Conn.Raw, as Plan:
//
//	err := conn.Raw(func(dc any) error {
//	    s, ok := dc.(interface {
//	        DatabaseStats(ctx context.Context) (firebirdsql.DatabaseStats, error)
//	    })
//	    if !ok {
//	        return errors.New("stats are not available")
//	    }
//	    stats, err = s.DatabaseStats(ctx)
//	    return err
//	})
func (fc *firebirdsqlConn) DatabaseStats(ctx context.Context) (stats DatabaseStats, err error) {
	if err := fc.checkWire(); err != nil {
		return DatabaseStats{}, err
	}
	err = fc.wp.withContextDeadline(ctx, func() error {
		for size := 8 * BUFFER_LEN; ; size = min(size*4, statsBufferLimit) {
			if err := fc.wp.opInfoDatabaseBuffer(statsItems, size); err != nil {
				return err
			}
			_, _, buf, err := fc.wp.opResponse()
			if err != nil {
				return err
			}
			var truncated bool
			stats, truncated, err = decodeStats(buf)
			if err != nil || !truncated {
				return err
			}
			if size >= statsBufferLimit {
				return ErrStatsTruncated
			}
		}
	})
	return stats, err
}

func (p *wireProtocol) opInfoDatabaseBuffer(items []byte, size int) error {
	p.debugPrint("opInfoDatabaseBuffer")
	p.packInt(op_info_database)
	p.packInt(p.dbHandle)
	p.packInt(0)
	p.packBytes(items)
	p.packInt(int32(size))
	_, err := p.sendPackets()
	return err
}

// decodeStats reads an op_info_database response to statsItems.
func decodeStats(buf []byte) (s DatabaseStats, truncated bool, err error) {
	s.Tables = map[int]TableStats{}
	for len(buf) > 0 {
		item := buf[0]
		switch item {
		case isc_info_end:
			return s, false, nil
		case isc_info_truncated:
			return s, true, nil
		}
		if len(buf) < 3 {
			return s, false, errStatsResponse
		}
		n := int(bytes_to_uint16(buf[1:3]))
		if len(buf) < 3+n {
			return s, false, errStatsResponse
		}
		data := buf[3 : 3+n]
		buf = buf[3+n:]
		if err := s.set(item, data); err != nil {
			return s, false, err
		}
	}
	return s, false, nil
}

func (s *DatabaseStats) set(item byte, data []byte) error {
	switch item {
	case isc_info_reads:
		return setCounter(&s.Reads, data)
	case isc_info_writes:
		return setCounter(&s.Writes, data)
	case isc_info_fetches:
		return setCounter(&s.Fetches, data)
	case isc_info_marks:
		return setCounter(&s.Marks, data)
	}
	field := func(t *TableStats) *int64 {
		switch item {
		case isc_info_read_seq_count:
			return &t.SeqReads
		case isc_info_read_idx_count:
			return &t.IdxReads
		case isc_info_insert_count:
			return &t.Inserts
		case isc_info_update_count:
			return &t.Updates
		case isc_info_delete_count:
			return &t.Deletes
		case isc_info_backout_count:
			return &t.Backouts
		case isc_info_purge_count:
			return &t.Purges
		case isc_info_expunge_count:
			return &t.Expunges
		}
		return nil
	}
	if field(&TableStats{}) == nil {
		return nil // an item we did not ask for
	}
	// Entries are a 2-byte relation ID and a 4-byte count. The server sends
	// 8 bytes for a count over 2^31; that cannot be told from the layout,
	// so such counters are not supported.
	if len(data)%6 != 0 {
		return errStatsResponse
	}
	for ; len(data) > 0; data = data[6:] {
		id := int(bytes_to_uint16(data[0:2]))
		t := s.Tables[id]
		*field(&t) = int64(bytes_to_int32(data[2:6]))
		s.Tables[id] = t
	}
	return nil
}

func setCounter(dst *int64, data []byte) error {
	switch len(data) {
	case 4:
		*dst = int64(bytes_to_int32(data))
	case 8:
		*dst = bytes_to_int64(data)
	default:
		return errStatsResponse
	}
	return nil
}
