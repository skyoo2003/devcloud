// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/stretchr/testify/require"
)

// md5 of "0123456789"
const digitsETag = `"781e5e245d69b566979b86e28d23f2c7"`

func s3Call(t *testing.T, p *S3Provider, method, target, body string, headers ...string) *plugin.Response {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := p.HandleRequest(context.Background(), "", req)
	require.NoError(t, err)
	return resp
}

func requireS3Error(t *testing.T, resp *plugin.Response, status int, code string) {
	t.Helper()
	require.Equal(t, status, resp.StatusCode, string(resp.Body))
	var body errorResult
	require.NoError(t, xml.Unmarshal(resp.Body, &body))
	require.Equal(t, code, body.Code)
}

func newDigitsProvider(t *testing.T) *S3Provider {
	p := newTestProvider(t)
	require.Equal(t, 200, s3Call(t, p, "PUT", "/b", "").StatusCode)
	require.Equal(t, 200, s3Call(t, p, "PUT", "/b/k", "0123456789").StatusCode)
	require.Equal(t, 200, s3Call(t, p, "PUT", "/b/empty", "").StatusCode)
	return p
}

func TestReadRange(t *testing.T) {
	p := newDigitsProvider(t)
	for _, tc := range []struct{ key, header, body, contentRange string }{
		{"k", "bytes=0-3", "0123", "bytes 0-3/10"},
		{"k", "bytes=4-", "456789", "bytes 4-9/10"},
		{"k", "bytes=-3", "789", "bytes 7-9/10"},
		{"k", "bytes=-30", "0123456789", "bytes 0-9/10"},
		{"k", "bytes=8-99999999999999999999", "89", "bytes 8-9/10"},
		// S3 does not support several ranges, and RFC 9110 has a server ignore
		// a range that is not valid.
		{"k", "bytes=0-1,3-4", "0123456789", ""},
		{"k", "bytes=5-2", "0123456789", ""},
		{"k", "bytes=-", "0123456789", ""},
		{"k", "bytes=a-b", "0123456789", ""},
		{"k", "items=0-3", "0123456789", ""},
		{"empty", "", "", ""},
	} {
		t.Run(tc.key+" "+tc.header, func(t *testing.T) {
			status := 200
			if tc.contentRange != "" {
				status = 206
			}
			for _, method := range []string{"GET", "HEAD"} {
				resp := s3Call(t, p, method, "/b/"+tc.key, "", "Range", tc.header)
				require.Equal(t, status, resp.StatusCode, method)
				require.Equal(t, tc.contentRange, resp.Headers["Content-Range"], method)
				require.Equal(t, fmt.Sprint(len(tc.body)), resp.Headers["Content-Length"], method)
				require.Equal(t, "bytes", resp.Headers["Accept-Ranges"], method)
				if method == "GET" {
					require.Equal(t, tc.body, string(resp.Body))
				}
			}
		})
	}
	for _, tc := range [][2]string{{"k", "bytes=10-"}, {"k", "bytes=50-60"}, {"k", "bytes=-0"}, {"empty", "bytes=0-3"}, {"empty", "bytes=-3"}} {
		for _, method := range []string{"GET", "HEAD"} {
			requireS3Error(t, s3Call(t, p, method, "/b/"+tc[0], "", "Range", tc[1]), 416, "InvalidRange")
		}
	}

	// A resumed download of a changed object has to start again.
	require.Equal(t, 206, s3Call(t, p, "GET", "/b/k", "", "Range", "bytes=4-", "If-Range", digitsETag).StatusCode)
	require.Equal(t, "0123456789", string(s3Call(t, p, "GET", "/b/k", "", "Range", "bytes=4-", "If-Range", `"old"`).Body))
}

func TestReadPartNumber(t *testing.T) {
	p := newDigitsProvider(t)
	require.Equal(t, "0123456789", string(s3Call(t, p, "GET", "/b/k?partNumber=1", "").Body))
	for _, method := range []string{"GET", "HEAD"} {
		requireS3Error(t, s3Call(t, p, method, "/b/k?partNumber=2", ""), 416, "InvalidPartNumber")
	}
}

func TestReadConditions(t *testing.T) {
	p := newDigitsProvider(t)
	modified := s3Call(t, p, "HEAD", "/b/k", "").Headers["Last-Modified"]
	at, err := http.ParseTime(modified)
	require.NoError(t, err, "clients send Last-Modified back as a condition")
	before := at.Add(-time.Hour).Format(http.TimeFormat)
	plain := strings.Trim(digitsETag, `"`)

	for _, tc := range []struct {
		headers []string
		status  int
	}{
		{[]string{"If-Match", digitsETag}, 200},
		{[]string{"If-Match", plain}, 200},
		{[]string{"If-Match", "*"}, 200},
		{[]string{"If-Match", `"x", ` + digitsETag}, 200},
		{[]string{"If-Match", `"x"`}, 412},
		{[]string{"If-None-Match", digitsETag}, 304},
		{[]string{"If-None-Match", plain}, 304},
		{[]string{"If-None-Match", "W/" + digitsETag}, 304},
		{[]string{"If-None-Match", "*"}, 304},
		{[]string{"If-None-Match", `"x"`}, 200},
		{[]string{"If-Modified-Since", modified}, 304},
		{[]string{"If-Modified-Since", before}, 200},
		{[]string{"If-Modified-Since", "not a date"}, 200},
		{[]string{"If-Unmodified-Since", modified}, 200},
		{[]string{"If-Unmodified-Since", before}, 412},
		// The two combinations that the S3 API reference spells out.
		{[]string{"If-Match", digitsETag, "If-Unmodified-Since", before}, 200},
		{[]string{"If-None-Match", digitsETag, "If-Modified-Since", before}, 304},
		{[]string{"If-None-Match", `"x"`, "If-Modified-Since", modified}, 200},
		{[]string{"If-Match", `"x"`, "Range", "bytes=0-3"}, 412},
		{[]string{"If-Match", digitsETag, "Range", "bytes=0-3"}, 206},
	} {
		for _, method := range []string{"GET", "HEAD"} {
			t.Run(method+" "+strings.Join(tc.headers, " "), func(t *testing.T) {
				resp := s3Call(t, p, method, "/b/k", "", tc.headers...)
				if tc.status == 412 {
					requireS3Error(t, resp, 412, "PreconditionFailed")
					return
				}
				require.Equal(t, tc.status, resp.StatusCode)
				require.Equal(t, digitsETag, resp.Headers["ETag"])
				if tc.status == 304 {
					require.Empty(t, resp.Body)
				}
			})
		}
	}
}

// Releases up to v1.6.0 stored the ETag of PutObject without quotes and that of
// a multipart upload with them.
func TestETagIsQuotedEverywhere(t *testing.T) {
	for _, stored := range []string{digitsETag, strings.Trim(digitsETag, `"`)} {
		t.Run(stored, func(t *testing.T) {
			p := newDigitsProvider(t)
			require.Equal(t, digitsETag, s3Call(t, p, "PUT", "/b/k", "0123456789").Headers["ETag"])
			_, err := p.metaStore.store.DB().Exec(`UPDATE objects SET etag=? WHERE key='k'`, stored)
			require.NoError(t, err)

			require.Equal(t, digitsETag, s3Call(t, p, "GET", "/b/k", "").Headers["ETag"])
			require.Equal(t, digitsETag, s3Call(t, p, "HEAD", "/b/k", "").Headers["ETag"])
			for _, query := range []string{"?prefix=k", "?prefix=k&delimiter=/", "?list-type=2&prefix=k"} {
				var list listBucketResult
				require.NoError(t, xml.Unmarshal(s3Call(t, p, "GET", "/b"+query, "").Body, &list))
				require.Len(t, list.Contents, 1)
				require.Equal(t, digitsETag, list.Contents[0].ETag)
			}
			var copied copyObjectResult
			require.NoError(t, xml.Unmarshal(s3Call(t, p, "PUT", "/b/copy", "", "X-Amz-Copy-Source", "/b/k").Body, &copied))
			require.Equal(t, digitsETag, copied.ETag)
			require.Equal(t, 304, s3Call(t, p, "GET", "/b/k", "", "If-None-Match", digitsETag).StatusCode)
			require.Equal(t, 200, s3Call(t, p, "PUT", "/b/k", "new", "If-Match", digitsETag).StatusCode)
		})
	}
}

// conditionalWriters are the three operations that create an object. Each
// returns a function that sends the request which would commit the write.
var conditionalWriters = map[string]func(*testing.T, *S3Provider, string) func(...string) *plugin.Response{
	"PutObject": func(t *testing.T, p *S3Provider, key string) func(...string) *plugin.Response {
		return func(h ...string) *plugin.Response { return s3Call(t, p, "PUT", "/b/"+key, "new", h...) }
	},
	"CopyObject": func(t *testing.T, p *S3Provider, key string) func(...string) *plugin.Response {
		require.Equal(t, 200, s3Call(t, p, "PUT", "/b/source", "new").StatusCode)
		return func(h ...string) *plugin.Response {
			return s3Call(t, p, "PUT", "/b/"+key, "", append(h, "X-Amz-Copy-Source", "/b/source")...)
		}
	},
	"CompleteMultipartUpload": func(t *testing.T, p *S3Provider, key string) func(...string) *plugin.Response {
		var upload initiateMultipartUploadResult
		require.NoError(t, xml.Unmarshal(s3Call(t, p, "POST", "/b/"+key+"?uploads", "").Body, &upload))
		etag := s3Call(t, p, "PUT", "/b/"+key+"?partNumber=1&uploadId="+upload.UploadID, "new").Headers["ETag"]
		return func(h ...string) *plugin.Response {
			return s3Call(t, p, "POST", "/b/"+key+"?uploadId="+upload.UploadID,
				"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>"+etag+"</ETag></Part></CompleteMultipartUpload>", h...)
		}
	},
}

func TestWriteConditions(t *testing.T) {
	for name, writer := range conditionalWriters {
		t.Run(name, func(t *testing.T) {
			p := newDigitsProvider(t)
			write := writer(t, p, "k")
			requireS3Error(t, write("If-None-Match", "*"), 412, "PreconditionFailed")
			requireS3Error(t, write("If-Match", `"x"`), 412, "PreconditionFailed")
			requireS3Error(t, write("If-None-Match", `"x"`), 400, "InvalidArgument")
			require.Equal(t, "0123456789", string(s3Call(t, p, "GET", "/b/k", "").Body))
			require.Equal(t, 200, write("If-Match", strings.Trim(digitsETag, `"`)).StatusCode)
			require.Equal(t, "new", string(s3Call(t, p, "GET", "/b/k", "").Body))

			write = writer(t, p, "absent")
			requireS3Error(t, write("If-Match", digitsETag), 404, "NoSuchKey")
			require.Equal(t, 404, s3Call(t, p, "HEAD", "/b/absent", "").StatusCode)
			require.Equal(t, 200, write("If-None-Match", "*").StatusCode)
		})
	}
}

func TestCopyObjectSourceConditions(t *testing.T) {
	p := newDigitsProvider(t)
	requireS3Error(t, s3Call(t, p, "PUT", "/b/copy", "", "X-Amz-Copy-Source", "/b/k", "X-Amz-Copy-Source-If-Match", `"x"`), 412, "PreconditionFailed")
	require.Equal(t, 404, s3Call(t, p, "HEAD", "/b/copy", "").StatusCode)
	require.Equal(t, 200, s3Call(t, p, "PUT", "/b/copy", "", "X-Amz-Copy-Source", "/b/k", "X-Amz-Copy-Source-If-Match", digitsETag).StatusCode)
}

func TestConcurrentConditionalWritesHaveOneWinner(t *testing.T) {
	for name, writer := range conditionalWriters {
		for _, condition := range [][2]string{{"If-None-Match", "*"}, {"If-Match", digitsETag}} {
			t.Run(name+" "+condition[0], func(t *testing.T) {
				p := newDigitsProvider(t)
				key := "k"
				if condition[0] == "If-None-Match" {
					key = "created"
				}
				statuses := make([]int, 16)
				start := make(chan struct{})
				var wg sync.WaitGroup
				for i := range statuses {
					write := writer(t, p, key)
					wg.Go(func() {
						<-start
						statuses[i] = write(condition[0], condition[1]).StatusCode
					})
				}
				close(start)
				wg.Wait()
				count := map[int]int{}
				for _, status := range statuses {
					count[status]++
				}
				require.Equal(t, map[int]int{200: 1, 412: 15}, count)
			})
		}
	}
}
