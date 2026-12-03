// Copyright 2026 The frp Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestReplacementDelay(t *testing.T) {
	ctl := &Control{}

	// Connections that lived in the pool for a while are replaced at once,
	// however many of them break.
	for range 10 {
		require.Zero(t, ctl.replacementDelay(time.Minute))
	}

	// The first quick break in a row is replaced at once, later ones back off.
	require.Zero(t, ctl.replacementDelay(10*time.Millisecond))
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 20 * time.Second, 20 * time.Second}
	for i, base := range want {
		d := ctl.replacementDelay(10 * time.Millisecond)
		require.GreaterOrEqual(t, d, base/2, "quick break %d", i+2)
		require.Less(t, d, base*3/2, "quick break %d", i+2)
	}

	// A long-lived break in between does not end the row ...
	require.Zero(t, ctl.replacementDelay(time.Minute))
	require.NotZero(t, ctl.replacementDelay(10*time.Millisecond))

	// ... but a quiet period does.
	ctl.quickBreakMu.Lock()
	ctl.lastQuickBreak = time.Now().Add(-quickBreakReset - time.Second)
	ctl.quickBreakMu.Unlock()
	require.Zero(t, ctl.replacementDelay(10*time.Millisecond))
	d := ctl.replacementDelay(10 * time.Millisecond)
	require.GreaterOrEqual(t, d, 500*time.Millisecond)
	require.Less(t, d, 1500*time.Millisecond)
}
