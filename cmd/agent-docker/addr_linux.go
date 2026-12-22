package main

import (
	"fmt"
	"net"

	"golang.org/x/sys/unix"
)

// addLoopbackAddress gives the namespace's loopback ip/32 next to 127.0.0.1.
func addLoopbackAddress(ip string) error {
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	for _, s := range []struct {
		req  uint
		addr net.IP
	}{{unix.SIOCSIFADDR, net.ParseIP(ip)}, {unix.SIOCSIFNETMASK, net.IPv4bcast}} {
		ifr, err := unix.NewIfreq("lo:relay")
		if err != nil {
			return err
		}
		if err := ifr.SetInet4Addr(s.addr.To4()); err != nil {
			return err
		}
		if err := unix.IoctlIfreq(fd, s.req, ifr); err != nil {
			return fmt.Errorf("address %s on lo: %w", ip, err)
		}
	}
	return nil
}
