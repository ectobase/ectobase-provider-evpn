// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cliflag has the flag types the binaries share.
package cliflag

import (
	"fmt"
	"net/netip"
	"strings"
)

// Strings is a repeatable flag; each use may also list values separated
// by commas.
type Strings []string

func (s *Strings) String() string { return strings.Join(*s, ",") }

func (s *Strings) Set(v string) error {
	for _, p := range strings.Split(v, ",") {
		if p = strings.TrimSpace(p); p != "" {
			*s = append(*s, p)
		}
	}
	return nil
}

// Prefixes parses each of s as a CIDR prefix.
func Prefixes(s []string) ([]netip.Prefix, error) {
	out := make([]netip.Prefix, 0, len(s))
	for _, v := range s {
		p, err := netip.ParsePrefix(v)
		if err != nil {
			return nil, fmt.Errorf("%q is not a CIDR prefix", v)
		}
		out = append(out, p.Masked())
	}
	return out, nil
}
