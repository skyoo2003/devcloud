// SPDX-License-Identifier: Apache-2.0

package sqs

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// longPoll runs under synctest, so the times below are exact and cost nothing.
type longPoll struct {
	store *QueueStore
	start time.Time
}

func newLongPoll(t *testing.T, attrs map[string]string) *longPoll {
	t.Helper()
	s := NewQueueStore(0)
	require.NoError(t, s.CreateQueueWithAttributes("q", testAccount, attrs))
	return &longPoll{store: s, start: time.Now()}
}

func (l *longPoll) receive(ctx context.Context, wait time.Duration) ([]*Message, time.Duration, error) {
	msgs, err := l.store.ReceiveMessageWait(ctx, "q", testAccount, 10, 30, wait)
	return msgs, time.Since(l.start), err
}

func TestLongPoll_WaitsOutAnEmptyQueue(t *testing.T) {
	for _, tc := range []struct {
		name  string
		attrs map[string]string
		wait  time.Duration
		want  time.Duration
	}{
		{"request", nil, 20 * time.Second, 20 * time.Second},
		{"queue default", map[string]string{"ReceiveMessageWaitTimeSeconds": "5"}, queueDefaultWait, 5 * time.Second},
		{"request overrides queue", map[string]string{"ReceiveMessageWaitTimeSeconds": "5"}, 0, 0},
		{"no default", nil, queueDefaultWait, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				msgs, took, err := newLongPoll(t, tc.attrs).receive(t.Context(), tc.wait)
				require.NoError(t, err)
				assert.Empty(t, msgs)
				assert.Equal(t, tc.want, took)
			})
		})
	}
}

func TestLongPoll_ReturnsAsSoonAsAMessageIsVisible(t *testing.T) {
	// Each case leaves the queue with nothing visible, and makes one message
	// visible three seconds into the wait.
	const at = 3 * time.Second
	inFlight := func(t *testing.T, s *QueueStore, visibility int) string {
		_, err := s.SendMessage("q", testAccount, "hi")
		require.NoError(t, err)
		msgs, err := s.ReceiveMessage("q", testAccount, 1, visibility)
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		return msgs[0].ReceiptHandle
	}
	for name, arrange := range map[string]func(*testing.T, *QueueStore) func(){
		"sent": func(t *testing.T, s *QueueStore) func() {
			return func() { _, _ = s.SendMessage("q", testAccount, "hi") }
		},
		"visibility timeout ran out": func(t *testing.T, s *QueueStore) func() {
			inFlight(t, s, int(at/time.Second))
			return func() {}
		},
		"visibility changed": func(t *testing.T, s *QueueStore) func() {
			receipt := inFlight(t, s, 600)
			return func() { _ = s.ChangeMessageVisibility(testAccount, "q", receipt, 0) }
		},
		"dead-lettered into the queue": func(t *testing.T, s *QueueStore) func() {
			require.NoError(t, s.CreateQueue("src", testAccount))
			require.NoError(t, s.SetQueueAttributes("src", testAccount, map[string]string{
				"RedrivePolicy": `{"maxReceiveCount":1,"deadLetterTargetArn":"arn:aws:sqs:us-east-1:` + testAccount + `:q"}`}))
			_, err := s.SendMessage("src", testAccount, "hi")
			require.NoError(t, err)
			_, err = s.ReceiveMessage("src", testAccount, 1, 0)
			require.NoError(t, err)
			return func() { _, _ = s.ReceiveMessage("src", testAccount, 1, 0) }
		},
		"moved from a dead-letter queue": func(t *testing.T, s *QueueStore) func() {
			dlq := "arn:aws:sqs:us-east-1:" + testAccount + ":dlq"
			require.NoError(t, s.CreateQueue("dlq", testAccount))
			require.NoError(t, s.SetQueueAttributes("q", testAccount, map[string]string{
				"RedrivePolicy": `{"maxReceiveCount":5,"deadLetterTargetArn":"` + dlq + `"}`}))
			_, err := s.SendMessage("dlq", testAccount, "hi")
			require.NoError(t, err)
			return func() { _, _ = s.StartMessageMoveTask(dlq, "", 0, testAccount) }
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := newLongPoll(t, nil)
				makeVisible := arrange(t, l.store)
				time.AfterFunc(at, makeVisible)
				msgs, took, err := l.receive(t.Context(), 20*time.Second)
				require.NoError(t, err)
				require.Len(t, msgs, 1)
				assert.Equal(t, "hi", msgs[0].Body)
				assert.Equal(t, at, took)
			})
		})
	}
}

func TestLongPoll_OneMessageGoesToOneWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newLongPoll(t, nil)
		got := make(chan int, 5)
		for range cap(got) {
			go func() {
				msgs, _, _ := l.receive(t.Context(), 20*time.Second)
				got <- len(msgs)
			}()
		}
		time.Sleep(time.Second)
		_, err := l.store.SendMessage("q", testAccount, "hi")
		require.NoError(t, err)
		total := 0
		for range cap(got) {
			total += <-got
		}
		assert.Equal(t, 1, total)
	})
}

func TestLongPoll_EndsEarly(t *testing.T) {
	const at = 2 * time.Second
	for name, tc := range map[string]struct {
		end  func(*QueueStore, context.CancelFunc)
		want error
	}{
		"client gone":   {func(_ *QueueStore, cancel context.CancelFunc) { cancel() }, nil},
		"drained":       {func(s *QueueStore, _ context.CancelFunc) { s.drain() }, nil},
		"queue deleted": {func(s *QueueStore, _ context.CancelFunc) { _ = s.DeleteQueue("q", testAccount) }, ErrQueueNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := newLongPoll(t, nil)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				time.AfterFunc(at, func() { tc.end(l.store, cancel) })
				msgs, took, err := l.receive(ctx, 20*time.Second)
				assert.ErrorIs(t, err, tc.want)
				assert.Empty(t, msgs)
				assert.Equal(t, at, took)
			})
		})
	}
}

func TestReceiveMessage_WaitTimeSecondsOverBothProtocols(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &SQSProvider{}
		require.NoError(t, p.Init(plugin.PluginConfig{}))
		require.NoError(t, p.store.CreateQueue("q", defaultAccountID))
		queueURL := p.store.QueueURL(defaultAccountID, "q")

		for _, protocol := range []string{"json", "query"} {
			for _, tc := range []struct{ seconds, status int }{{7, 200}, {0, 200}, {21, 400}, {-1, 400}} {
				var req *http.Request
				if protocol == "json" {
					body, err := json.Marshal(map[string]any{"QueueUrl": queueURL, "WaitTimeSeconds": tc.seconds})
					require.NoError(t, err)
					req = httptest.NewRequest(http.MethodPost, "/", strings.NewReader(string(body)))
					req.Header.Set("Content-Type", "application/x-amz-json-1.0")
				} else {
					form := url.Values{"QueueUrl": {queueURL}, "WaitTimeSeconds": {fmt.Sprint(tc.seconds)}}
					req = httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
					req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				}
				start := time.Now()
				resp, err := p.HandleRequest(t.Context(), "ReceiveMessage", req)
				require.NoError(t, err)
				assert.Equal(t, tc.status, resp.StatusCode, "%s %d: %s", protocol, tc.seconds, resp.Body)
				want := time.Duration(0)
				if tc.status == 200 {
					want = time.Duration(tc.seconds) * time.Second
				}
				assert.Equal(t, want, time.Since(start), "%s %d", protocol, tc.seconds)
			}
		}
	})
}

func TestLongPoll_WaitsAgainAfterADrainIsResumed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newLongPoll(t, nil)
		resume := l.store.drain()
		_, took, err := l.receive(t.Context(), 5*time.Second)
		require.NoError(t, err)
		assert.Zero(t, took)

		resume()
		_, took, err = l.receive(t.Context(), 5*time.Second)
		require.NoError(t, err)
		assert.Equal(t, 5*time.Second, took)
	})
}
