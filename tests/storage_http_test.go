package tests

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

func TestStorageHTTPValidation(t *testing.T) {
	if os.Getenv("DEMO_ENDPOINT") == "" {
		t.Skip("requires local storage runtime")
	}
	encoded := base64.StdEncoding.EncodeToString([]byte("/invalid/request"))
	cases := []struct {
		name, method, body string
		want               int
	}{
		{"method", http.MethodGet, "", 405}, {"empty", http.MethodPost, "", 400},
		{"malformed", http.MethodPost, "{", 400}, {"null", http.MethodPost, "null", 400},
		{"array", http.MethodPost, "[]", 400}, {"scalar", http.MethodPost, "true", 400},
		{"missing_operation", http.MethodPost, "{}", 400},
		{"invalid_utf8", http.MethodPost, string([]byte{0xff}), 400},
		{"bad_base64", http.MethodPost, `{"op":"put","key":"%%%","value":""}`, 400},
		{"non_string_key", http.MethodPost, `{"op":"put","key":3}`, 400},
		{"non_string_value", http.MethodPost, `{"op":"put","key":"` + encoded + `","value":true}`, 400},
		{"negative_limit", http.MethodPost, `{"op":"range","key":"` + encoded + `","limit":-1}`, 400},
		{"string_limit", http.MethodPost, `{"op":"range","key":"` + encoded + `","limit":"1"}`, 400},
		{"fractional_ttl", http.MethodPost, `{"op":"grant","id":"0","ttl":1.5}`, 400},
		{"too_large_lease_id", http.MethodPost, `{"op":"grant","id":"9223372036854775808","ttl":2}`, 400},
		{"negative_lease_id", http.MethodPost, `{"op":"keepalive","id":"-1"}`, 400},
		{"negative_watch_revision", http.MethodPost, `{"op":"events","key":"` + encoded + `","after_revision":-1}`, 400},
		{"unknown_operation", http.MethodPost, `{"op":"not-supported"}`, 400},
		{"ascii_size_limit", http.MethodPost, `{"op":"current","padding":"` + strings.Repeat("x", 17000) + `"}`, 413},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, tc.method, storageURL(t), bytes.NewBufferString(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			response, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			if err != nil {
				t.Fatal(err)
			}
			if response.StatusCode != tc.want {
				t.Fatalf("HTTP %d, want %d: %s", response.StatusCode, tc.want, body)
			}
			if tc.want == 405 && response.Header.Get("Allow") != "POST" {
				t.Fatal("missing Allow header")
			}
			var message struct {
				Error *struct {
					Code string `json:"code"`
				} `json:"error"`
			}
			if err = json.Unmarshal(body, &message); err != nil || message.Error == nil || message.Error.Code == "" {
				t.Fatalf("missing structured error: %s %v", body, err)
			}
		})
	}
}
