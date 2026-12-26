// SPDX-License-Identifier: Apache-2.0

package azurequeue

import (
	"bytes"
	"context"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

func newTestProvider(t *testing.T) *Provider {
	t.Helper()
	dir, err := os.MkdirTemp("", "devcloud-queue-test-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	p := &Provider{}
	err = p.Init(plugin.PluginConfig{DataDir: filepath.Join(dir, "queue")})
	require.NoError(t, err)
	return p
}

func TestQueueProvider_Metadata(t *testing.T) {
	p := newTestProvider(t)
	assert.Equal(t, "azurequeue", p.ServiceID())
	assert.Equal(t, "Azure Queue Storage", p.ServiceName())
	assert.Equal(t, plugin.ProtocolRESTXML, p.Protocol())
	assert.Equal(t, "azure", plugin.ProviderOf(p))
}

func TestQueueProvider_QueueLifecycle(t *testing.T) {
	p := newTestProvider(t)
	ctx := context.Background()

	// 1. Create Queue
	reqCreate := httptest.NewRequest(http.MethodPut, "/devstoreaccount1/my-test-queue", nil)
	resp, err := p.HandleRequest(ctx, "", reqCreate)
	require.NoError(t, err)
	assert.Equal(t, http.StatusCreated, resp.StatusCode)

	// 2. Duplicate create returns 204 No Content
	respDup, err := p.HandleRequest(ctx, "", reqCreate)
	require.NoError(t, err)
	assert.Equal(t, http.StatusNoContent, respDup.StatusCode)

	// 3. Get Queue Metadata
	reqMeta := httptest.NewRequest(http.MethodGet, "/devstoreaccount1/my-test-queue?comp=metadata", nil)
	respMeta, err := p.HandleRequest(ctx, "", reqMeta)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, respMeta.StatusCode)
	assert.Equal(t, "0", respMeta.Headers["x-ms-approximate-messages-count"])

	// 4. List Queues
	reqList := httptest.NewRequest(http.MethodGet, "/devstoreaccount1?comp=list", nil)
	respList, err := p.HandleRequest(ctx, "", reqList)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, respList.StatusCode)
	assert.Contains(t, string(respList.Body), "my-test-queue")

	// 5. Delete Queue
	reqDel := httptest.NewRequest(http.MethodDelete, "/devstoreaccount1/my-test-queue", nil)
	respDel, err := p.HandleRequest(ctx, "", reqDel)
	require.NoError(t, err)
	assert.Equal(t, http.StatusNoContent, respDel.StatusCode)

	// 6. Accessing deleted queue returns 404
	respGet404, err := p.HandleRequest(ctx, "", reqMeta)
	require.NoError(t, err)
	assert.Equal(t, http.StatusNotFound, respGet404.StatusCode)
}

func TestQueueProvider_MessageLifecycle(t *testing.T) {
	p := newTestProvider(t)
	ctx := context.Background()

	// Create queue
	reqCreate := httptest.NewRequest(http.MethodPut, "/devstoreaccount1/msg-queue", nil)
	_, err := p.HandleRequest(ctx, "", reqCreate)
	require.NoError(t, err)

	// 1. Put Message
	msgXML := `<QueueMessage><MessageText>hello world</MessageText></QueueMessage>`
	reqPut := httptest.NewRequest(http.MethodPost, "/devstoreaccount1/msg-queue/messages", bytes.NewReader([]byte(msgXML)))
	respPut, err := p.HandleRequest(ctx, "", reqPut)
	require.NoError(t, err)
	assert.Equal(t, http.StatusCreated, respPut.StatusCode)
	assert.Contains(t, string(respPut.Body), "<MessageId>")
	assert.Contains(t, string(respPut.Body), "<PopReceipt>")

	// 2. Peek Message
	reqPeek := httptest.NewRequest(http.MethodGet, "/devstoreaccount1/msg-queue/messages?peekonly=true", nil)
	respPeek, err := p.HandleRequest(ctx, "", reqPeek)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, respPeek.StatusCode)
	assert.Contains(t, string(respPeek.Body), "hello world")

	// 3. Get Messages
	reqGet := httptest.NewRequest(http.MethodGet, "/devstoreaccount1/msg-queue/messages", nil)
	respGet, err := p.HandleRequest(ctx, "", reqGet)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, respGet.StatusCode)
	assert.Contains(t, string(respGet.Body), "hello world")
	assert.Contains(t, string(respGet.Body), "<DequeueCount>1</DequeueCount>")

	// 4. Clear Messages
	reqClear := httptest.NewRequest(http.MethodDelete, "/devstoreaccount1/msg-queue/messages", nil)
	respClear, err := p.HandleRequest(ctx, "", reqClear)
	require.NoError(t, err)
	assert.Equal(t, http.StatusNoContent, respClear.StatusCode)

	// 5. Peek after clear returns empty list
	respPeekEmpty, err := p.HandleRequest(ctx, "", reqPeek)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, respPeekEmpty.StatusCode)
	assert.NotContains(t, string(respPeekEmpty.Body), "hello world")
}

func TestQueueProvider_ReceiptsAndRanges(t *testing.T) {
	p := newTestProvider(t)
	send := func(method, path, body string, headers ...string) *plugin.Response {
		t.Helper()
		req := httptest.NewRequest(method, "/devstoreaccount1"+path, bytes.NewReader([]byte(body)))
		for i := 0; i < len(headers); i += 2 {
			req.Header.Set(headers[i], headers[i+1])
		}
		resp, err := p.HandleRequest(t.Context(), "", req)
		require.NoError(t, err)
		return resp
	}
	first := func(resp *plugin.Response) (m XMLMessageResponse) {
		t.Helper()
		var list XMLQueueMessagesList
		require.NoError(t, xml.Unmarshal(resp.Body, &list), string(resp.Body))
		require.Len(t, list.Messages, 1)
		return list.Messages[0]
	}
	assert.Equal(t, 201, send("PUT", "/q", "", "x-ms-meta-a", "1").StatusCode)
	assert.Equal(t, 204, send("PUT", "/q", "", "x-ms-meta-a", "1").StatusCode)
	assert.Equal(t, 409, send("PUT", "/q", "", "x-ms-meta-a", "2").StatusCode)
	assert.Equal(t, 400, send("PUT", "/q?comp=acl", "").StatusCode)

	put := first(send("POST", "/q/messages?messagettl=-1", "<QueueMessage><MessageText>one</MessageText></QueueMessage>"))
	assert.Equal(t, "Fri, 31 Dec 9999 23:59:59 GMT", put.ExpirationTime)
	peek := first(send("GET", "/q/messages?peekonly=true", ""))
	assert.Empty(t, peek.PopReceipt)
	assert.Empty(t, peek.TimeNextVisible)
	require.NotNil(t, peek.DequeueCount)
	assert.Equal(t, 0, *peek.DequeueCount)

	got := first(send("GET", "/q/messages", ""))
	message := "/q/messages/" + got.MessageID
	stale := send("DELETE", message+"?popreceipt="+put.PopReceipt, "")
	assert.Equal(t, "PopReceiptMismatch", stale.Headers["x-ms-error-code"])
	assert.Equal(t, 400, send("DELETE", message, "").StatusCode)

	update := send("PUT", message+"?visibilitytimeout=0&popreceipt="+got.PopReceipt, "<QueueMessage><MessageText>two</MessageText></QueueMessage>")
	assert.Equal(t, 204, update.StatusCode)
	assert.NotEmpty(t, update.Headers["x-ms-time-next-visible"])
	assert.Equal(t, "two", *first(send("GET", "/q/messages?peekonly=true", "")).MessageText)
	assert.Equal(t, 400, send("PUT", message+"?visibilitytimeout=0&popreceipt="+got.PopReceipt, "").StatusCode)
	update = send("PUT", message+"?visibilitytimeout=0&popreceipt="+update.Headers["x-ms-popreceipt"], "")
	assert.Equal(t, 204, update.StatusCode)
	assert.Equal(t, "two", *first(send("GET", "/q/messages?peekonly=true", "")).MessageText)
	assert.Equal(t, 204, send("DELETE", message+"?popreceipt="+update.Headers["x-ms-popreceipt"], "").StatusCode)
	assert.Equal(t, 404, send("DELETE", message+"?popreceipt="+update.Headers["x-ms-popreceipt"], "").StatusCode)

	for _, call := range [][2]string{
		{"GET", "numofmessages=0"}, {"GET", "numofmessages=33"}, {"GET", "visibilitytimeout=0"}, {"GET", "visibilitytimeout=x"},
		{"POST", "messagettl=0"}, {"POST", "messagettl=-2"}, {"POST", "messagettl=5&visibilitytimeout=5"}, {"POST", "visibilitytimeout=604801"},
	} {
		resp := send(call[0], "/q/messages?"+call[1], "<QueueMessage><MessageText>x</MessageText></QueueMessage>")
		assert.Equal(t, "OutOfRangeQueryParameterValue", resp.Headers["x-ms-error-code"], call)
	}
}
