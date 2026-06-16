package storage

import (
	"testing"
)

func TestMemEngineBasic(t *testing.T) {
	me := NewMemEngine()

	// Key not found initially
	_, err := me.Get("key1")
	if err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}

	// Put
	err = me.Put("key1", "val1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Get
	val, err := me.Get("key1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if val != "val1" {
		t.Fatalf("expected val1, got %s", val)
	}

	// Delete
	err = me.Delete("key1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Get again
	_, err = me.Get("key1")
	if err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound after delete, got %v", err)
	}
}

func TestMemEngineRangeScan(t *testing.T) {
	me := NewMemEngine()
	_ = me.Put("b", "2")
	_ = me.Put("a", "1")
	_ = me.Put("d", "4")
	_ = me.Put("c", "3")

	// RangeScan ["a", "d")
	pairs, err := me.RangeScan("a", "d")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(pairs) != 3 {
		t.Fatalf("expected 3 pairs, got %d", len(pairs))
	}
	expected := []struct{ k, v string }{
		{"a", "1"},
		{"b", "2"},
		{"c", "3"},
	}
	for i, exp := range expected {
		if pairs[i].Key != exp.k || pairs[i].Value != exp.v {
			t.Fatalf("at index %d: expected {%s, %s}, got {%s, %s}", i, exp.k, exp.v, pairs[i].Key, pairs[i].Value)
		}
	}

	// RangeScan ["b", "") scans to the end
	pairs, err = me.RangeScan("b", "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(pairs) != 3 {
		t.Fatalf("expected 3 pairs, got %d", len(pairs))
	}
}

func TestMemEngineState(t *testing.T) {
	me := NewMemEngine()
	_ = me.Put("k1", "v1")
	_ = me.Put("k2", "v2")

	state := me.GetState()
	if len(state) != 2 || state["k1"] != "v1" || state["k2"] != "v2" {
		t.Fatalf("unexpected state content: %v", state)
	}

	me2 := NewMemEngine()
	err := me2.SetState(state)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	val, _ := me2.Get("k1")
	if val != "v1" {
		t.Fatalf("expected v1, got %s", val)
	}
}
