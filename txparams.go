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
	"database/sql/driver"
	"errors"
	"time"
)

// TxIsolation is the isolation of a transaction started with TxParams.
type TxIsolation int

// Isolation levels of TxParams.
const (
	// TxReadCommitted is READ COMMITTED RECORD_VERSION: a read does not wait
	// for a newer uncommitted version, it reads the last committed one.
	TxReadCommitted TxIsolation = iota
	// TxReadCommittedNoRecVersion is READ COMMITTED NO RECORD_VERSION: a read
	// waits for (or, with NoWait, fails on) a newer uncommitted version.
	TxReadCommittedNoRecVersion
	// TxReadCommittedReadConsistency is READ COMMITTED READ CONSISTENCY
	// (Firebird 4+): every statement sees one snapshot.
	TxReadCommittedReadConsistency
	// TxSnapshot is SNAPSHOT (concurrency).
	TxSnapshot
	// TxSnapshotTableStability is SNAPSHOT TABLE STABILITY (consistency).
	TxSnapshotTableStability
)

// isc_tpb_read_consistency selects READ CONSISTENCY (Firebird 4+).
const isc_tpb_read_consistency = 22

// TxParams are the transaction parameters database/sql cannot express:
// isolation beyond sql.IsolationLevel, NOWAIT and a lock timeout.
type TxParams struct {
	Isolation TxIsolation
	ReadOnly  bool
	// NoWait makes a lock conflict fail at once. Otherwise the transaction
	// waits for the conflicting one, at most LockTimeout when it is set.
	NoWait bool
	// LockTimeout bounds a lock wait, in whole seconds (Firebird 2.0+).
	// Zero waits without a limit. Ignored with NoWait.
	LockTimeout time.Duration
}

var errTxParams = errors.New("firebirdsql: invalid transaction parameters")

type txParamsKey struct{}

// WithTxParams returns a context that makes BeginTx start the transaction
// with p; the isolation and read-only flag of sql.TxOptions are then
// ignored. A context without them begins as before.
//
//	ctx = firebirdsql.WithTxParams(ctx, firebirdsql.TxParams{
//	    Isolation:   firebirdsql.TxSnapshot,
//	    LockTimeout: 10 * time.Second,
//	})
//	tx, err := db.BeginTx(ctx, nil)
//
// The context also bounds Commit, as for any BeginTx (see database/sql).
func WithTxParams(ctx context.Context, p TxParams) context.Context {
	return context.WithValue(ctx, txParamsKey{}, p)
}

func txParamsFrom(ctx context.Context) (TxParams, bool) {
	p, ok := ctx.Value(txParamsKey{}).(TxParams)
	return p, ok
}

// TPB returns the transaction parameter buffer of p.
func (p TxParams) TPB() ([]byte, error) {
	if p.LockTimeout < 0 || p.LockTimeout > time.Duration(1<<31-1)*time.Second {
		return nil, errTxParams
	}
	tpb := []byte{isc_tpb_version3}
	if p.ReadOnly {
		tpb = append(tpb, isc_tpb_read)
	} else {
		tpb = append(tpb, isc_tpb_write)
	}
	switch {
	case p.NoWait:
		tpb = append(tpb, isc_tpb_nowait)
	default:
		tpb = append(tpb, isc_tpb_wait)
		if secs := int32((p.LockTimeout + time.Second - 1) / time.Second); secs > 0 {
			tpb = append(tpb, isc_tpb_lock_timeout, 4)
			tpb = append(tpb, int32_to_bytes(secs)...)
		}
	}
	switch p.Isolation {
	case TxReadCommitted:
		tpb = append(tpb, isc_tpb_read_committed, isc_tpb_rec_version)
	case TxReadCommittedNoRecVersion:
		tpb = append(tpb, isc_tpb_read_committed, isc_tpb_no_rec_version)
	case TxReadCommittedReadConsistency:
		tpb = append(tpb, isc_tpb_read_committed, isc_tpb_read_consistency)
	case TxSnapshot:
		tpb = append(tpb, isc_tpb_concurrency)
	case TxSnapshotTableStability:
		tpb = append(tpb, isc_tpb_consistency)
	default:
		return nil, errTxParams
	}
	return tpb, nil
}

// beginParams is firebirdsqlConn.begin with the TPB of p.
func (fc *firebirdsqlConn) beginParams(p TxParams) (driver.Tx, error) {
	tpb, err := p.TPB()
	if err != nil {
		return nil, err
	}
	tx, err := newFirebirdsqlTx(fc, ISOLATION_LEVEL_READ_COMMITED, false, false)
	if err != nil {
		return nil, err
	}
	tx.tpb = tpb
	if err := tx.begin(); err != nil {
		// As in begin: after a server error the connection is still usable.
		var fbErr *FbError
		if !errors.As(err, &fbErr) {
			fc.wp.desynced = true
		}
		return nil, err
	}
	tx.prev = fc.tx
	fc.tx = tx
	return driver.Tx(tx), nil
}
