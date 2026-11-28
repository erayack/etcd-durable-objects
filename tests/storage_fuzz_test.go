package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"testing"
	"time"
)

func FuzzStorageRPC(f *testing.F) {
	if os.Getenv("DEMO_ENDPOINT") == "" {
		f.Skip("requires local storage runtime")
	}
	for _, seed := range [][]byte{[]byte(`{"op":"current"}`), []byte("null"), []byte("{}"), []byte(`{"op":"put","key":"/","value":[]}`), {0xff}} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		if len(body) > 20000 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, storageURL(t), bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		payload, err := io.ReadAll(io.LimitReader(response.Body, 65536))
		if err != nil {
			t.Fatal(err)
		}
		if response.StatusCode >= 500 {
			t.Fatalf("storage crashed with HTTP %d for %q", response.StatusCode, body)
		}
		if response.StatusCode != 200 && response.StatusCode != 400 && response.StatusCode != 413 {
			t.Fatalf("unexpected HTTP %d", response.StatusCode)
		}
		var decoded map[string]any
		if err = json.Unmarshal(payload, &decoded); err != nil {
			t.Fatalf("invalid response: %s", payload)
		}
	})
}
