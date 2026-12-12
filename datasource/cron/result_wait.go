package cron

import "context"

// Only the request context bounds completion; child emission contexts do not
// cancel unrelated branches of the same activation.
type resultWait struct{}

func newResultWait() *resultWait { return &resultWait{} }
func (wait *resultWait) await(ctx context.Context, result <-chan struct{}) error {
	// Prefer a terminal result that has already reached the input. Its handler
	// may cancel the emitted context immediately after reporting completion.
	select {
	case <-result:
		return nil
	default:
	}
	var err error
	select {
	case <-result:
		return nil
	case <-ctx.Done():
		err = ctx.Err()
	}
	select {
	case <-result:
		return nil
	default:
		return err
	}
}
