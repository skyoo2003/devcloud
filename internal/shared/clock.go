// SPDX-License-Identifier: Apache-2.0

package shared

import (
	"sync"
	"time"
)

var (
	lastTimeMu sync.Mutex
	lastTime   time.Time
)

// UniqueTime returns the current time in UTC, or a nanosecond after the last
// time it returned if the clock has not moved since. An ETag made from it changes
// with every write, also on Windows, where the clock can stand still for
// milliseconds.
func UniqueTime() time.Time {
	lastTimeMu.Lock()
	defer lastTimeMu.Unlock()
	now := time.Now().UTC().Round(0)
	if !now.After(lastTime) {
		now = lastTime.Add(time.Nanosecond)
	}
	lastTime = now
	return now
}
