//go:build !windows

package meshexchange

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func lockPartial(f *os.File) error {
	err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return ErrPartialInUse
	}
	return err
}
