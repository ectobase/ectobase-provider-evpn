// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package node

import (
	"os"
	"testing"

	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
)

func TestMain(m *testing.M) {
	if dir := os.Getenv(envAgent); dir != "" {
		os.Exit(agentProcess(dir))
	}
	os.Exit(userns.Main(m))
}
