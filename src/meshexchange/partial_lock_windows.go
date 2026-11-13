package meshexchange

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

// The lock lives on the partial file and is released when its handle closes.
func lockPartial(f *os.File) error {
	var overlapped windows.Overlapped
	// Windows locks are mandatory. Keep the lock beyond the maximum file size.
	overlapped.OffsetHigh = 1
	err := windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &overlapped)
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
		return ErrPartialInUse
	}
	return err
}
