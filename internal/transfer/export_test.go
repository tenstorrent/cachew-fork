package transfer

// ResetInstalled detaches any totals a test installed, so later tests start
// without one.
func ResetInstalled() { installed.Store(nil) }
