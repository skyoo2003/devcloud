// SPDX-License-Identifier: Apache-2.0

package shared

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestUniqueTimeAdvancesWhenTheClockDoesNot(t *testing.T) {
	ahead := time.Now().UTC().Round(0).Add(time.Hour)
	lastTimeMu.Lock()
	lastTime = ahead
	lastTimeMu.Unlock()
	t.Cleanup(func() { lastTime = time.Time{} })
	assert.Equal(t, ahead.Add(time.Nanosecond), UniqueTime())
	assert.Equal(t, ahead.Add(2*time.Nanosecond), UniqueTime())
}
