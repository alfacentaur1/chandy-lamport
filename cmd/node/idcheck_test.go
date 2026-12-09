package main

import (
	"net"
	"strings"
	"testing"
)

func TestIDWarning(t *testing.T) {
	addrs := []net.Addr{
		&net.IPNet{IP: net.ParseIP("127.0.0.1"), Mask: net.CIDRMask(8, 32)},
		&net.IPNet{IP: net.ParseIP("192.168.56.11"), Mask: net.CIDRMask(24, 32)},
		&net.IPAddr{IP: net.ParseIP("fe80::1")},
	}
	cases := []struct {
		id   string
		warn string // "" = no warning, else a part of it
	}{
		{"127.0.0.1:8081", ""},
		{"[::1]:8081", ""},
		{"192.168.56.11:8081", ""},
		{"[fe80::1]:8081", ""},
		{"192.168.56.12:8082", "not an address of this machine"},
		{"0.0.0.0:8081", "not a reachable address"},
		{"localhost:8081", "not an IP address"},
		{"A", "not host:port"},
	}
	for _, tc := range cases {
		got := idWarning(tc.id, addrs)
		if (tc.warn == "") != (got == "") || !strings.Contains(got, tc.warn) {
			t.Errorf("idWarning(%q) = %q, want %q", tc.id, got, tc.warn)
		}
	}
}
