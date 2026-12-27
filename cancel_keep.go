package firebirdsql

import (
	"context"
	"errors"
	"time"
)

// settleCancel handles the end of a statement with the DSN option
// cancel_keep_conn. err is what the server answered. When it answered, the wire
// is in step, and the connection with its transaction can go on, canceled
// context or not: settled is true, and res is the outcome of the statement. That
// may be success: the server had finished before it saw the cancel. The caller
// must not look at ctx again, a cancel after this point stops nothing.
func (stmt *firebirdsqlStmt) settleCancel(ctx context.Context, err error) (settled bool, res error) {
	if !stmt.fc.wp.cancelKeepConn {
		return false, err
	}
	var fe *FbError
	if err != nil && !errors.As(err, &fe) {
		return false, err // no answer
	}
	if ctx.Err() == nil {
		return true, err
	}
	if fe != nil {
		for _, code := range fe.GDSCodes {
			if code == ISCCancelled {
				return true, err
			}
		}
	}
	// The cancel came late: it would hit the next statement.
	if cerr := stmt.fc.wp.clearCancel(); cerr != nil {
		return false, cerr
	}
	return true, err
}

// probeCancel sends a request after op_cancel, with cancel_keep_conn. Firebird
// holds back the reply to a statement while more input has come, and op_cancel
// is input without a reply of its own: a cancel that meets the end of the
// statement would leave the client waiting for ever.
func (p *wireProtocol) probeCancel() bool {
	return p.cancelKeepConn && p.opInfoDatabase(pingInfoItems) == nil
}

// readProbe reads the reply to probeCancel, which follows the reply to the
// statement; err is what that one said.
func (p *wireProtocol) readProbe(err error) error {
	var fe *FbError
	if err != nil && !errors.As(err, &fe) {
		return err // out of step already
	}
	// The late cancel may hit the probe instead: that says nothing about the
	// statement.
	if _, _, _, perr := p.opResponseTimeout(abandonReadTimeout); perr != nil && !errors.As(perr, &fe) {
		return perr
	}
	return err
}

// clearCancel takes back an op_cancel that has not stopped anything: the server
// forgets it when cancels are disabled. There are no replies to these packets.
func (p *wireProtocol) clearCancel() error {
	if err := p.opCancel(fb_cancel_disable); err != nil {
		return err
	}
	return p.opCancel(fb_cancel_enable)
}

// withPrepare is withContextDeadline for the short exchanges before a statement
// runs. op_cancel has nothing to stop there, and breaking off costs the
// connection: with cancel_keep_conn a canceled exchange gets some time to end.
func (p *wireProtocol) withPrepare(ctx context.Context, fn func() error) error {
	if !p.cancelKeepConn || ctx.Done() == nil {
		return p.withContextDeadline(ctx, fn)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	late, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	if dl, ok := ctx.Deadline(); ok {
		var cancelDeadline context.CancelFunc
		late, cancelDeadline = context.WithDeadline(late, dl)
		defer cancelDeadline()
	}
	stop := context.AfterFunc(ctx, func() {
		timer := time.NewTimer(p.cancelHardDropGrace)
		defer timer.Stop()
		select {
		case <-timer.C:
			cancel()
		case <-late.Done():
		}
	})
	defer stop()
	if err := p.withContextDeadline(late, fn); err != nil {
		return err
	}
	return ctx.Err() // in step with the server: nothing to discard
}
