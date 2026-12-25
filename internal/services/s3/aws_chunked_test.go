// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"encoding/xml"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUploadsAreStoredWithoutChunkFraming(t *testing.T) {
	signature := ";chunk-signature=" + strings.Repeat("a", 64)
	for _, tc := range []struct{ payload, body string }{
		{"STREAMING-UNSIGNED-PAYLOAD-TRAILER", "4\r\n0123\r\n6\r\n456789\r\n0\r\nx-amz-checksum-crc32:pmhPmw==\r\n\r\n"},
		{"STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "A" + signature + "\r\n0123456789\r\n0" + signature + "\r\n\r\n"},
	} {
		t.Run(tc.payload, func(t *testing.T) {
			p := newDigitsProvider(t)
			headers := []string{"Content-Encoding", "aws-chunked", "X-Amz-Content-Sha256", tc.payload, "X-Amz-Decoded-Content-Length", "10"}
			require.Equal(t, digitsETag, s3Call(t, p, "PUT", "/b/put", tc.body, headers...).Headers["ETag"])
			require.Equal(t, "0123456789", string(s3Call(t, p, "GET", "/b/put", "").Body))

			var upload initiateMultipartUploadResult
			require.NoError(t, xml.Unmarshal(s3Call(t, p, "POST", "/b/parts?uploads", "").Body, &upload))
			part := s3Call(t, p, "PUT", "/b/parts?partNumber=1&uploadId="+upload.UploadID, tc.body, headers...)
			require.Equal(t, digitsETag, part.Headers["ETag"])

			// A body that was cut short must not replace the object.
			for _, broken := range []string{tc.body[:15], "not chunked", strings.Replace(tc.body, "0123", "", 1)} {
				requireS3Error(t, s3Call(t, p, "PUT", "/b/put", broken, headers...), 400, "IncompleteBody")
			}
			headers[5] = "11"
			requireS3Error(t, s3Call(t, p, "PUT", "/b/put", tc.body, headers...), 400, "IncompleteBody")
			require.Equal(t, "0123456789", string(s3Call(t, p, "GET", "/b/put", "").Body))
		})
	}
}
