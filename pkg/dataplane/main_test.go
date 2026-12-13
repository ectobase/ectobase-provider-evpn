// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package dataplane

import (
	"os"
	"testing"

	"github.com/ectobase/ectobase-provider-evpn/internal/userns"
)

func TestMain(m *testing.M) { os.Exit(userns.Main(m)) }
