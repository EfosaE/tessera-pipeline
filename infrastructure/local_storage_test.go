package infrastructure_test

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/EfosaE/tessera-pipeline/infrastructure"
)

func TestLocalStore(t *testing.T) {
	s, err := infrastructure.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := s.Put(ctx, "datasets/d1/raw/original.jsonl", strings.NewReader("hello")); err != nil {
		t.Fatal(err)
	}
	// overwrite is idempotent
	if err := s.Put(ctx, "datasets/d1/raw/original.jsonl", strings.NewReader("hello2")); err != nil {
		t.Fatal(err)
	}
	rc, err := s.Get(ctx, "datasets/d1/raw/original.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(rc)
	rc.Close()
	if string(b) != "hello2" {
		t.Fatalf("got %q", b)
	}
	if err := s.Put(ctx, "../escape.txt", strings.NewReader("x")); err == nil {
		t.Fatal("path traversal must be rejected")
	}
	if ok, _ := s.Exists(ctx, "nope"); ok {
		t.Fatal("should not exist")
	}
	if err := s.Delete(ctx, "datasets/d1/raw/original.jsonl"); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.Exists(ctx, "datasets/d1/raw/original.jsonl"); err != nil || ok {
		t.Fatalf("deleted object exists = %v, error = %v", ok, err)
	}
	if err := s.Delete(ctx, "datasets/d1/raw/original.jsonl"); err != nil {
		t.Fatalf("deleting an already-removed object should be harmless: %v", err)
	}
}
