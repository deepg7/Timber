package checker

import (
	"testing"

	"p3/history"
	"p3/timber"
)

func rec(topic string, n, pos uint64, data string) timber.Record {
	return timber.Record{Topic: topic, TopicNum: n, GlobalPos: pos, Data: []byte(data), PublisherID: "pub-1", Seq: pos}
}

// The log that every test run below is built around.
var (
	o0   = rec("orders", 0, 0, "o0")
	p0   = rec("payments", 0, 1, "p0")
	o1   = rec("orders", 1, 2, "o1")
	o2   = rec("orders", 2, 3, "o2")
	full = []timber.Record{o0, p0, o1, o2}

	// o0Again is a second copy of o0, stored right after it.
	o0Again = timber.Record{Topic: "orders", TopicNum: 1, GlobalPos: 1, Data: o0.Data, PublisherID: o0.PublisherID, Seq: o0.Seq}

	// other is a different record, from another publisher, at o1's places.
	other = timber.Record{Topic: "orders", TopicNum: 1, GlobalPos: 2, Data: []byte("other"), PublisherID: "pub-2", Seq: 0}
)

// published returns the events of a publish acknowledged at r's places.
func published(proc string, r timber.Record) []history.Event {
	invoke := history.Event{Proc: proc, Op: history.Publish, Phase: history.Invoke,
		Topic: r.Topic, Data: r.Data, PublisherID: r.PublisherID, Seq: r.Seq}
	ok := invoke
	ok.Phase, ok.TopicNum, ok.GlobalPos = history.OK, r.TopicNum, r.GlobalPos
	return []history.Event{invoke, ok}
}

// sent returns Invoke events for recs with no result, as for publishes
// still waiting when the run ended. Their records may be in the logs
// without an acknowledgement.
func sent(recs ...timber.Record) []history.Event {
	var events []history.Event
	for _, r := range recs {
		events = append(events, published("pub", r)[0])
	}
	return events
}

// resent returns the events of a publish acknowledged at r's places that
// the client sent twice.
func resent(proc string, r timber.Record) []history.Event {
	e := published(proc, r)
	resend := history.Event{Proc: proc, Op: history.Publish, Phase: history.Resend, PublisherID: r.PublisherID, Seq: r.Seq}
	return []history.Event{e[0], resend, e[1]}
}

// concurrent interleaves two publishes so both are invoked before either
// is acknowledged.
func concurrent(a, b []history.Event) []history.Event {
	return []history.Event{a[0], b[0], a[1], b[1]}
}

// read returns the events of one read that starts at from and returns got.
func read(proc string, from map[string]uint64, got ...timber.Record) []history.Event {
	return []history.Event{
		{Proc: proc, Op: history.Read, Phase: history.Invoke, Positions: from},
		{Proc: proc, Op: history.Read, Phase: history.OK, Records: got},
	}
}

func restart(proc string) []history.Event {
	return []history.Event{{Proc: proc, Op: history.Restart}}
}

func run(parts ...[]history.Event) []history.Event {
	var events []history.Event
	for _, p := range parts {
		events = append(events, p...)
	}
	return events
}

type pos = map[string]uint64

func TestCheck(t *testing.T) {
	cases := []struct {
		name   string
		events []history.Event
		logs   [][]timber.Record
		want   string // the only property that must be violated; "" for a clean run
	}{
		{
			name: "clean run",
			events: run(
				published("pub-1", o0), published("pub-2", p0), published("pub-1", o1),
				read("reader-1", pos{"orders": 0, "payments": 0}, o0, p0),
				read("reader-1", pos{"orders": 1, "payments": 1}, o1),
				read("reader-2", pos{"orders": 1}, o1, o2), // starts in the middle
				read("reader-2", pos{"orders": 3}),         // nothing new yet
				restart("reader-1"),
				read("reader-1", pos{"orders": 0}, o0), // replays after a restart
				published("pub-2", o2),                 // read before its ack arrived
			),
			logs: [][]timber.Record{full, full, full},
		},

		// Agreement.
		{
			name:   "readers see different records at one topic number",
			events: run(read("reader-1", pos{"orders": 1}, o1), read("reader-2", pos{"orders": 1}, other)),
			want:   "agreement",
		},
		{
			name: "readers see different records at one global position",
			events: run(
				read("reader-1", pos{"payments": 0}, p0),
				read("reader-2", pos{"orders": 1}, rec("orders", 1, 1, "o1-at-@1")),
			),
			want: "agreement",
		},
		{
			name:   "a broker's log disagrees with a reader",
			events: run(sent(o0, p0, other), read("reader-1", pos{"orders": 1}, o1)),
			logs:   [][]timber.Record{{o0, p0, other}},
			want:   "agreement",
		},
		{
			name:   "brokers' logs disagree",
			events: sent(o0, p0, o1, o2, other),
			logs:   [][]timber.Record{full, {o0, p0, other, o2}},
			want:   "agreement",
		},

		// Order without gaps.
		{
			name:   "a gap",
			events: read("reader-1", pos{"orders": 0}, o0, o2),
			want:   "order",
		},
		{
			name: "a repeat without a restart",
			events: run(
				read("reader-1", pos{"orders": 0}, o0, o1),
				read("reader-1", pos{"orders": 1}, o1),
			),
			want: "order",
		},
		{
			name:   "starts after the requested number",
			events: read("reader-1", pos{"orders": 0}, o1),
			want:   "order",
		},
		{
			name: "a later read skips ahead",
			events: run(
				read("reader-1", pos{"orders": 0}, o0),
				read("reader-1", pos{"orders": 2}, o2),
			),
			want: "order",
		},
		{
			name:   "a read with no recorded start",
			events: []history.Event{{Proc: "reader-1", Op: history.Read, Phase: history.OK, Records: []timber.Record{o0}}},
			want:   "order",
		},

		// Durability.
		{
			name:   "an acknowledged record is missing from one broker",
			events: run(sent(full...), published("pub-1", o0), published("pub-1", o1)),
			logs:   [][]timber.Record{full, full, {o0, p0}},
			want:   "durability",
		},
		{
			name:   "a broker holds another record where one was acknowledged",
			events: run(sent(o0, p0, other), published("pub-1", o1)),
			logs:   [][]timber.Record{{o0, p0, other}},
			want:   "durability",
		},
		{
			name:   "a read returns another record where one was acknowledged",
			events: run(published("pub-1", o1), read("reader-1", pos{"orders": 1}, other)),
			want:   "durability",
		},
		{
			name:   "two publishes acknowledged at the same place",
			events: concurrent(published("pub-1", o1), published("pub-2", other)),
			want:   "durability",
		},

		// No vanishing records.
		{
			name:   "a record read but missing from a broker's final log",
			events: run(sent(full...), read("reader-1", pos{"orders": 0}, o0, o1)),
			logs:   [][]timber.Record{full, {o0, p0}},
			want:   "no vanishing records",
		},

		// Real-time order.
		{
			name:   "a publish started after another was acknowledged sits before it",
			events: run(published("pub-1", o1), published("pub-1", p0)), // p0 is at @1, o1 at @2
			want:   "real-time order",
		},
		{
			name: "a publish started after another in its topic has a lower number",
			events: run(
				published("pub-1", o1),
				published("pub-2", rec("orders", 0, 3, "late")), // after o1 globally, but numbered before it
			),
			want: "real-time order",
		},
		{
			name:   "concurrent publishes may land in either order",
			events: concurrent(published("pub-1", o1), published("pub-1", p0)),
		},

		// No invented records.
		{
			name: "a record no client published",
			logs: [][]timber.Record{{o0}},
			want: "no invented records",
		},
		{
			name:   "a published record stored with other data",
			events: sent(rec("orders", 0, 0, "sent data")),
			logs:   [][]timber.Record{{o0}},
			want:   "no invented records",
		},
		{
			name:   "a second copy of a record that was never resent",
			events: published("pub-1", o0),
			logs:   [][]timber.Record{{o0, o0Again}},
			want:   "no invented records",
		},
		{
			name:   "a second copy of a resent record",
			events: resent("pub-1", o0),
			logs:   [][]timber.Record{{o0, o0Again}},
		},
		{
			name: "a new leader's epoch record is not a client's",
			logs: [][]timber.Record{{{Topic: epochTopic, Data: []byte("2"), PublisherID: "broker-1", Seq: 2}}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vs := Check(tc.events, tc.logs)
			if tc.want == "" {
				for _, v := range vs {
					t.Errorf("unexpected violation: %v", v)
				}
				return
			}
			if len(vs) == 0 {
				t.Fatalf("no violation found, want %s", tc.want)
			}
			for _, v := range vs {
				if v.Property != tc.want {
					t.Errorf("violation of the wrong property: %v", v)
				}
			}
		})
	}
}
