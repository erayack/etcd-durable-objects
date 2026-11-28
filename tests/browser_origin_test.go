package tests

import (
	"bytes"
	"net/http"
	"os"
	"testing"
)

func TestStorageRejectsBrowserOrigin(t *testing.T) {
	if os.Getenv("DEMO_ENDPOINT") == "" {
		t.Skip("requires local storage runtime")
	}
	request, err := http.NewRequest(http.MethodPost, storageURL(t), bytes.NewBufferString(`{"op":"current"}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Origin", "https://untrusted.example")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusForbidden {
		t.Fatalf("browser-origin RPC returned %d", response.StatusCode)
	}
}
