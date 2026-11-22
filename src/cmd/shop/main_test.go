package main

import "testing"

// The replay is the demo's end-of-run proof, and dedupe is its core: a
// retry or a resend can store one order's charge twice, and revenue must
// count it once.
func TestDedupe(t *testing.T) {
	tests := []struct {
		name    string
		raw     []order
		unique  int64
		revenue int64
	}{
		{"clean", []order{{OrderID: "o-1", AmountCents: 1500}, {OrderID: "o-2", AmountCents: 450}}, 2, 1950},
		{"duplicate charge counts once", []order{{OrderID: "o-1", AmountCents: 1500}, {OrderID: "o-1", AmountCents: 1500}}, 1, 1500},
		{"empty", nil, 0, 0},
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
