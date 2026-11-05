package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type failingReader struct {
	read bool
}

func (r *failingReader) Read(buffer []byte) (int, error) {
	if r.read {
		return 0, errors.New("forced read failure")
	}
	r.read = true
	return copy(buffer, "partial"), nil
}

func TestSelectedInstruments(t *testing.T) {
	selected, err := selectedInstruments("xauusd")
	if err != nil {
		t.Fatalf("selectedInstruments returned error: %v", err)
	}
	if len(selected) != 1 || selected[0] != "XAUUSD" {
		t.Fatalf("unexpected selection: %#v", selected)
	}
}

func TestWriteFileAtomically(t *testing.T) {
	target := filepath.Join(t.TempDir(), "ticks.bi5")
	if err := writeFileAtomically(target, strings.NewReader("complete")); err != nil {
		t.Fatalf("writeFileAtomically returned error: %v", err)
	}
	content, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("failed to read target: %v", err)
	}
	if string(content) != "complete" {
		t.Fatalf("got %q, want complete", content)
	}
}

func TestWriteFileAtomicallyRemovesPartialFile(t *testing.T) {
	target := filepath.Join(t.TempDir(), "ticks.bi5")
	if err := writeFileAtomically(target, &failingReader{}); err == nil {
		t.Fatal("writeFileAtomically returned nil error")
	}
	for _, path := range []string{target, target + ".part"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("incomplete path %s still exists", path)
		}
	}
}
