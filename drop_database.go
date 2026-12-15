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
)

// DropDatabase deletes the database this connection is attached to. The
// server refuses while other attachments exist, and the connection then stays
// usable. On success the attachment is gone with the database: the connection
// serves nothing more and leaves the pool.
//
// Open transactions of the connection are rolled back first.
//
// Because the concrete connection type is unexported, reach it through
// sql.Conn.Raw, the same way as WireCipher:
//
//	err := conn.Raw(func(dc any) error {
//	    d, ok := dc.(interface{ DropDatabase(ctx context.Context) error })
//	    if !ok {
//	        return errors.New("dropping a database is not available")
//	    }
//	    return d.DropDatabase(ctx)
//	})
func (fc *firebirdsqlConn) DropDatabase(ctx context.Context) error {
	if err := fc.checkWire(); err != nil {
		return err
	}
	err := fc.wp.withContextDeadline(ctx, func() error {
		for tx := range fc.transactionSet {
			if err := tx.Rollback(); err != nil {
				return err
			}
		}
		if err := fc.wp.opDropDatabase(); err != nil {
			return err
		}
		_, _, _, err := fc.wp.opResponse()
		return err
	})
	if err != nil {
		return err
	}
	// Nothing to detach from: Close only drops the socket, and IsValid keeps
	// the connection out of the pool.
	fc.wp.desynced = true
	return nil
}
