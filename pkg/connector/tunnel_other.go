//go:build !linux

package connector

import (
	"errors"
	"syscall"
)

func (tunnelSource) bind(string, string, syscall.RawConn) error {
	return errors.New("WhatsApp tunnel routing requires Linux")
}
