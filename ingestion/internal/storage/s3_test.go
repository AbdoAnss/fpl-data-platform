package storage

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestCreateIsConditional(t *testing.T) {
	var mu sync.Mutex
	var storedBody, storedRunID string
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		switch r.Method {
		case http.MethodHead:
			if storedRunID == "" {
				w.WriteHeader(http.StatusNotFound)
			}
		case http.MethodPut:
			if r.Header.Get("If-None-Match") != "*" {
				t.Error("PUT lacks If-None-Match: *")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if storedRunID != "" {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			storedBody = string(body)
			storedRunID = r.Header.Get("X-Amz-Meta-Run-Id")
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	server := httptest.NewServer(handler)
	defer server.Close()
	store := S3{bucket: "test-bucket", client: s3.New(s3.Options{
		Region:           "us-east-1",
		BaseEndpoint:     aws.String(server.URL),
		UsePathStyle:     true,
		Credentials:      credentials.NewStaticCredentialsProvider("test", "test", ""),
		RetryMaxAttempts: 1,
	})}

	const key = "bronze/bootstrap-static/test.json"
	if exists, err := store.Exists(t.Context(), key); err != nil || exists {
		t.Fatalf("missing object: exists = %v, error = %v", exists, err)
	}
	if created, err := store.CreateIfMissing(t.Context(), key, []byte("{ \"version\": 1 }\n"), map[string]string{"run-id": "first"}); !created || err != nil {
		t.Fatalf("first PUT: created = %v, error = %v", created, err)
	}
	if created, err := store.CreateIfMissing(t.Context(), key, []byte(`{"version":2}`), map[string]string{"run-id": "second"}); created || err != nil {
		t.Fatalf("second PUT: created = %v, error = %v", created, err)
	}
	if exists, err := store.Exists(t.Context(), key); err != nil || !exists {
		t.Fatalf("stored object: exists = %v, error = %v", exists, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if storedBody != "{ \"version\": 1 }\n" || storedRunID != "first" {
		t.Fatalf("stored body %q, run ID %q", storedBody, storedRunID)
	}
}
