// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

//go:build race

package fabric

// raceEnabled: the race detector slows everything down several times, so
// timing bounds are not checked.
const raceEnabled = true
