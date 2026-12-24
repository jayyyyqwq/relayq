package relayq_test

import "runtime"

// goexit ends the calling goroutine after running its deferred calls, the way
// testing.T.FailNow does.
func goexit() { runtime.Goexit() }
