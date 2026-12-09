package main

import (
	"fmt"
	"net"
)

// idWarning explains why the host part of a node ID is not an address
// of this machine, or returns "". The ID should be <IP of this
// machine>:<REST port>: other machines and the scripts reach the node's
// REST API there. A loopback address is fine for local runs. The code
// itself never connects to that address, so this is only a warning.
// addrs are the machine's interface addresses (net.InterfaceAddrs).
func idWarning(id string, addrs []net.Addr) string {
	host, _, err := net.SplitHostPort(id)
	if err != nil {
		return fmt.Sprintf("ID %q is not host:port", id)
	}
	ip := net.ParseIP(host)
	switch {
	case ip == nil:
		return fmt.Sprintf("host %q of the ID is not an IP address", host)
	case ip.IsLoopback():
		return ""
	case ip.IsUnspecified():
		return fmt.Sprintf("host %s of the ID is not a reachable address", host)
	}
	for _, a := range addrs {
		var own net.IP
		switch v := a.(type) {
		case *net.IPNet:
			own = v.IP
		case *net.IPAddr:
			own = v.IP
		}
		if own.Equal(ip) {
			return ""
		}
	}
	return fmt.Sprintf("host %s of the ID is not an address of this machine", host)
}
