package main

import (
	"encoding/json"
	"testing"
)

// The replay is the demo's end-of-run proof, and dedupe is its core: a
// retry or a resend can store one order's charge twice, and revenue must
// count it once.
func TestDedupe(t *testing.T) {
	pay := func(id string, cents int64) []byte {
		b, _ := json.Marshal(order{OrderID: id, AmountCents: cents})
		return b
	}
	tests := []struct {
		name    string
		raw     [][]byte
		unique  int64
		revenue int64
	}{
		{"clean", [][]byte{pay("o-1", 1500), pay("o-2", 450)}, 2, 1950},
		{"duplicate charge counts once", [][]byte{pay("o-1", 1500), pay("o-1", 1500)}, 1, 1500},
		{"empty", nil, 0, 0},
		{"bad record skipped", [][]byte{[]byte("not json"), pay("o-1", 450)}, 1, 450},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			unique, revenue := dedupe(tc.raw)
			if unique != tc.unique || revenue != tc.revenue {
				t.Errorf("dedupe = (%d, %d), want (%d, %d)", unique, revenue, tc.unique, tc.revenue)
			}
		})
	}
}
