package logging

import "time"

// NativeRecheckInterval is the native fallback's recheck interval, for the
// external fallback tests [LOG-S15].
func NativeRecheckInterval() time.Duration { return nativeRecheckInterval }

// SetNativeRecheckInterval shortens the recheck for a test and returns the
// function that restores it.
func SetNativeRecheckInterval(d time.Duration) (restore func()) {
	saved := nativeRecheckInterval
	nativeRecheckInterval = d
	return func() { nativeRecheckInterval = saved }
}
