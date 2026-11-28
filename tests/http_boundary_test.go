package tests

import (
	"bytes"
	"io"
	"net/http"
	"os"
	"testing"
)

func TestStorageBodyBoundaryAndContentType(t *testing.T) {
	if os.Getenv("DEMO_ENDPOINT") == "" {
		t.Skip("requires local storage runtime")
	}
	for _, tc := range []struct {
		name, contentType string
		size, want        int
	}{
		{"exact_limit", "application/json", 16384, 200},
		{"over_limit", "application/json", 16385, 413},
		{"text_plain", "text/plain", 64, 415},
		{"missing_type", "", 64, 415},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix, suffix := []byte(`{"op":"current","padding":"`), []byte(`"}`)
			body := append(prefix, bytes.Repeat([]byte("x"), tc.size-len(prefix)-len(suffix))...)
			body = append(body, suffix...)
			request, err := http.NewRequest(http.MethodPost, storageURL(t), bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			if tc.contentType != "" {
				request.Header.Set("Content-Type", tc.contentType)
			}
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			io.Copy(io.Discard, response.Body)
			if response.StatusCode != tc.want {
				t.Fatalf("HTTP %d, want %d", response.StatusCode, tc.want)
			}
		})
	}
}
