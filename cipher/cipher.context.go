package cipher

import "context"

// cipherContext returns ctx, or a background context for a nil one.
func cipherContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}
