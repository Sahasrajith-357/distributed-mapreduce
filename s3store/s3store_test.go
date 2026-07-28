package s3store

import (
	"bytes"
	"testing"
)

func TestPutGetList(t *testing.T) {
	store, err := NewS3Store("http://127.0.0.1:9000", "mapreduce", "minioadmin", "minioadmin")
	if err != nil {
		t.Fatalf("new store: %v", err)
	}

	key := "test/hello"
	want := []byte("hello, object storage")

	if err := store.Put(key, want); err != nil {
		t.Fatalf("put: %v", err)
	}

	got, err := store.Get(key)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}

	keys, err := store.List("test/")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	found := false
	for _, k := range keys {
		if k == key {
			found = true
		}
	}
	if !found {
		t.Fatalf("List did not return %q; got %v", key, keys)
	}

	// Missing key returns an error (your Break 1, now asserted).
	if _, err := store.Get("test/does-not-exist"); err == nil {
		t.Fatalf("expected error getting missing key, got nil")
	}
}
