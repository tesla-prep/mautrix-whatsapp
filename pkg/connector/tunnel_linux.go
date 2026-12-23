package connector

import (
	"errors"
	"syscall"
)

// Bind before connect, including UDP DNS, TCP DNS fallback and both address families.
func (s tunnelSource) bind(network, _ string, raw syscall.RawConn) error {
	var addr syscall.Sockaddr
	switch network {
	case "tcp4", "udp4":
		if !s.v4.IsValid() {
			return nil
		}
		addr = &syscall.SockaddrInet4{Addr: s.v4.As4()}
	case "tcp6", "udp6":
		if !s.v6.IsValid() {
			return nil
		}
		addr = &syscall.SockaddrInet6{Addr: s.v6.As16()}
	default:
		return errors.New("unsupported WhatsApp socket type")
	}
	var bindErr error
	if err := raw.Control(func(fd uintptr) { bindErr = syscall.Bind(int(fd), addr) }); err != nil {
		return err
	}
	return bindErr
}
