// SPDX-License-Identifier: Apache-2.0

package cloudwatchlogs

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCompilePattern(t *testing.T) {
	const (
		badRequest = "[ERROR 400] BAD REQUEST"
		arguments  = "[ERROR 420] INVALID ARGUMENTS"
		info       = "[INFO] REQUEST FAILED"
		access     = `127.0.0.1 Prod frank [10/Oct/2000:13:25:15 -0700] "GET /index.html HTTP/1.0" 404 1534`
		event      = `{"eventType":"UpdateTrail","ip":"111.111.111.111","keys":["value","other"],"list":[{"id":1},{"id":2}],"none":null,"on":true,"cluster.name":"c","status":404,"big":1e3,"activity-type":"AUTH_FAILURE"}`
	)
	// The patterns and answers come from the AWS documentation, except the last group.
	for _, tc := range []struct {
		pattern string
		yes, no []string
	}{
		{pattern: "", yes: []string{badRequest, ""}},
		{pattern: `" "`, yes: []string{badRequest, "x"}},
		{pattern: "ERROR", yes: []string{badRequest, arguments}, no: []string{info, "error"}},
		{pattern: "ERROR ARGUMENTS", yes: []string{arguments}, no: []string{badRequest}},
		{pattern: "?ERROR ?ARGUMENTS", yes: []string{badRequest, arguments}, no: []string{info}},
		{pattern: "?ERROR ?ARGUMENTS REQUEST", yes: []string{badRequest, info}, no: []string{arguments}},
		{pattern: `"BAD REQUEST"`, yes: []string{badRequest}, no: []string{"REQUEST BAD"}},
		{pattern: `?"BAD REQUEST" ?nothing`, yes: []string{badRequest}, no: []string{info}},
		{pattern: "ERROR -ARGUMENTS", yes: []string{badRequest}, no: []string{arguments, info}},
		{pattern: `-"BAD REQUEST"`, yes: []string{arguments}, no: []string{badRequest}},
		{pattern: "%ERROR 4[01]0%", yes: []string{badRequest}, no: []string{arguments}},

		{pattern: `{ $.eventType = "UpdateTrail" }`, yes: []string{event}, no: []string{badRequest, `{}`, `{"eventType":"x"}`, `"UpdateTrail"`}},
		{pattern: `{ $.ip != 123.123.* }`, yes: []string{event}, no: []string{`{"ip":"123.123.1.1"}`}},
		{pattern: `{$.keys[0] = "value"}`, yes: []string{event}, no: []string{`{"keys":["other","value"]}`}},
		{pattern: `{ $.keys[*] = %oth.{2}% }`, yes: []string{event}, no: []string{`{"keys":["value"]}`}},
		{pattern: `{ $.* = %111\.111\.111\.1[0-9]{1,2}% }`, yes: []string{event}, no: []string{`{"ip":"1.1.1.1"}`}},
		{pattern: `{ $.['cluster.name'] = "c" }`, yes: []string{event}},
		{pattern: `{ $.none IS NULL }`, yes: []string{event}, no: []string{`{"none":1}`, `{}`}},
		{pattern: `{ $.on IS TRUE }`, yes: []string{event}, no: []string{`{"on":false}`, `{"on":[]}`}},
		{pattern: `{ $.missing NOT EXISTS }`, yes: []string{event}, no: []string{`{"missing":null}`}},
		{pattern: `{ $.list[1].id = 2 }`, yes: []string{event}},
		{pattern: `{ $.status >= 404 && $.big = 1e+3 }`, yes: []string{event}, no: []string{`{"status":403,"big":1000}`}},
		{pattern: `{ $.status = 4* }`, yes: []string{event}, no: []string{`{"status":500}`}},
		{pattern: `{ $.activity-type = "AUTH_FAILURE" }`, yes: []string{event}},
		{pattern: `{ $.a = 1 || $.b = 2 && $.c = 3 }`, yes: []string{`{"a":1}`, `{"b":2,"c":3}`}, no: []string{`{"b":2}`}},
		{pattern: `{ ($.a = 1 || $.b = 2) && $.c = 3 }`, yes: []string{`{"a":1,"c":3}`}, no: []string{`{"a":1}`}},

		{pattern: `[ip=%127\.0\.0\.[1-9]%, user, username, timestamp, request =*.html*, status_code = 4*, bytes]`, yes: []string{access}, no: []string{badRequest}},
		{pattern: `[..., request =*.html*, status_code = 404 || status_code = 410, bytes > 1000]`, yes: []string{access}, no: []string{"a.html 500 1534", "a.html 404 10"}},
		{pattern: `[w1=ERROR || w1=WARNING, w2]`, yes: []string{"ERROR 09/25/2014 12:00:02 Failed", "WARNING x"}, no: []string{"INFO x", "ERROR"}},
		{pattern: `[w1!=ERROR && w1!=WARNING, w2]`, yes: []string{"INFO x y"}, no: []string{"ERROR x"}},

		{pattern: `"say \"hi\""`, yes: []string{`they say "hi"`}, no: []string{"say hi"}},
		{pattern: "오류", yes: []string{"치명적 오류 발생"}, no: []string{"정상"}},
	} {
		matches, err := compilePattern(tc.pattern)
		require.NoError(t, err, tc.pattern)
		for _, message := range tc.yes {
			assert.True(t, matches(message), "%s should match %s", tc.pattern, message)
		}
		for _, message := range tc.no {
			assert.False(t, matches(message), "%s should not match %s", tc.pattern, message)
		}
	}
}

func TestCompilePattern_RefusesInvalid(t *testing.T) {
	for text, message := range map[string]string{
		// Recorded from AWS.
		`no OldImage"`: `Invalid character(s) in term '"'`,
		"ConditionalCheckFailedException: The conditional request failed": "Invalid character(s) in term ':'",
		`"ConditionalCheckFailedException`:                                `Invalid character(s) in term '"ConditionalCheckFailedException'`,
		"Cannot read properties of undefined (reading 'replace')":         "Invalid character(s) in term '('",
		"{ $.level = ":            "If a filter pattern starts with '{' it must end with '}'",
		"{ $.path = /a/doc-a3f }": "Invalid character(s) in term '/'",
		// Not recorded.
		"{ }":              "",
		"{ $.a }":          "",
		"{ $.a > b }":      "",
		"{ $.a = 1 && }":   "",
		"{ ($.a = 1 }":     "",
		"{ $.a = 1 $.b }":  "",
		"{ $.a = %[% }":    "",
		"[]":               "",
		"[a, b":            "",
		"[..., a, ..., b]": "",
		"?":                "",
	} {
		_, err := compilePattern(text)
		if message == "" {
			assert.Error(t, err, text)
		} else {
			assert.EqualError(t, err, message, text)
		}
	}
}
