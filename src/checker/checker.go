// Package checker checks a test run against Timber's specification. It
// takes the run's history (what every client did) and each broker's log at
// the end of the run, and reports every way they break a property.
//
// It checks three properties: agreement, order without gaps, and
// durability.
package checker

import (
	"bytes"
	"fmt"

	"p3/history"
	"p3/timber"
)

// Violation is one way a run broke the specification.
type Violation struct {
	Property string // "agreement", "order" or "durability"
	Detail   string
}

func (v Violation) String() string { return v.Property + ": " + v.Detail }

// Check returns every violation of the three properties in a run.
//
// events is the run's history, in time order. logs holds each broker's
// log, read after all faults have healed and every broker has caught up;
// logs[i][g] must be broker i's record at global position g, as
// storage.ReadAll returns it.
func Check(events []history.Event, logs [][]timber.Record) []Violation {
	var vs []Violation
	vs = append(vs, checkAgreement(events, logs)...)
	vs = append(vs, checkOrder(events)...)
	vs = append(vs, checkDurability(events, logs)...)
	return vs
}

// checkAgreement checks agreement: everyone who sees a record at a topic number,
// or at a global position, sees the same record there. "Everyone" is every
// reader, plus every broker's final log.
func checkAgreement(events []history.Event, logs [][]timber.Record) []Violation {
	type sighting struct {
		rec timber.Record
		by  string // who saw it, for the error message
	}
	first := map[string]sighting{} // place → the first record seen there
	var vs []Violation

	// see compares r with the first record seen at each of r's places.
	see := func(r timber.Record, by string) {
		for _, p := range places(r) {
			prev, ok := first[p]
			if !ok {
				first[p] = sighting{r, by}
				continue
			}
			if !same(prev.rec, r) {
				vs = append(vs, Violation{"agreement", fmt.Sprintf("at %s, %s saw %s but %s saw %s",
					p, prev.by, describe(prev.rec), by, describe(r))})
			}
		}
	}

	for _, e := range events {
		if e.Op == history.Read && e.Phase == history.OK {
			for _, r := range e.Records {
				see(r, e.Proc)
			}
		}
	}
	for i, log := range logs {
		for _, r := range log {
			see(r, fmt.Sprintf("broker %d", i))
		}
	}
	return vs
}

// checkOrder checks order without gaps: between restarts, a reader receives
// each topic's records in increasing number, starting at the number it
// asked for, with none skipped or repeated. A record from a topic the reader
// has no recorded read of is reported too, since its order can't be checked.
func checkOrder(events []history.Event) []Violation {
	var vs []Violation
	// next[reader][topic] is the topic number that reader must receive next.
	next := map[string]map[string]uint64{}

	for _, e := range events {
		switch {
		case e.Op == history.Restart:
			// A restarted reader may start from anywhere again.
			delete(next, e.Proc)

		case e.Op == history.Read && e.Phase == history.Invoke:
			// The first read of a topic sets where the reader starts in it.
			// After that, the reader must continue from what it received,
			// whatever later reads ask for.
			if next[e.Proc] == nil {
				next[e.Proc] = map[string]uint64{}
			}
			for topic, n := range e.Positions {
				if _, ok := next[e.Proc][topic]; !ok {
					next[e.Proc][topic] = n
				}
			}

		case e.Op == history.Read && e.Phase == history.OK:
			if next[e.Proc] == nil {
				next[e.Proc] = map[string]uint64{}
			}
			for _, r := range e.Records {
				want, ok := next[e.Proc][r.Topic]
				switch {
				case !ok:
					// The reader never asked for this topic, or the
					// recording lost where it started. Either way the order
					// can't be checked, and that must not pass as clean.
					vs = append(vs, Violation{"order", fmt.Sprintf("%s received %s#%d with no recorded read of %s",
						e.Proc, r.Topic, r.TopicNum, r.Topic)})
				case r.TopicNum != want:
					vs = append(vs, Violation{"order", fmt.Sprintf("%s received %s#%d, expected %s#%d",
						e.Proc, r.Topic, r.TopicNum, r.Topic, want)})
				}
				// Continue from the record received, so one problem is
				// reported once rather than for every record after it.
				next[e.Proc][r.Topic] = r.TopicNum + 1
			}
		}
	}
	return vs
}

// checkDurability checks durability: every acknowledged record is at the topic
// number and global position its acknowledgement reported, in every read
// of those places and in every broker's final log.
func checkDurability(events []history.Event, logs [][]timber.Record) []Violation {
	var vs []Violation

	// Collect the acknowledged records. Two different records acknowledged
	// at the same place means one of them is not where it was reported.
	var acked []timber.Record
	ackedAt := map[string]timber.Record{} // place → record acknowledged there
	for _, e := range events {
		if e.Op != history.Publish || e.Phase != history.OK {
			continue
		}
		r := e.PublishedRecord()
		acked = append(acked, r)
		for _, p := range places(r) {
			if prev, ok := ackedAt[p]; ok && !same(prev, r) {
				vs = append(vs, Violation{"durability", fmt.Sprintf("two publishes were acknowledged at %s: %s and %s",
					p, describe(prev), describe(r))})
			}
			ackedAt[p] = r
		}
	}

	// Every read of an acknowledged place returned the acknowledged record.
	for _, e := range events {
		if e.Op != history.Read || e.Phase != history.OK {
			continue
		}
		for _, r := range e.Records {
			for _, p := range places(r) {
				if a, ok := ackedAt[p]; ok && !same(a, r) {
					vs = append(vs, Violation{"durability", fmt.Sprintf("%s read %s at %s, where %s was acknowledged",
						e.Proc, describe(r), p, describe(a))})
				}
			}
		}
	}

	// Every broker's log holds every acknowledged record at its global
	// position. The record carries its topic and number, so this checks
	// the topic number too.
	for i, log := range logs {
		for _, a := range acked {
			switch {
			case a.GlobalPos >= uint64(len(log)):
				vs = append(vs, Violation{"durability", fmt.Sprintf("broker %d's log has %d records, so it is missing acknowledged %s",
					i, len(log), describe(a))})
			case !same(log[a.GlobalPos], a):
				vs = append(vs, Violation{"durability", fmt.Sprintf("broker %d holds %s at @%d, where %s was acknowledged",
					i, describe(log[a.GlobalPos]), a.GlobalPos, describe(a))})
			}
		}
	}
	return vs
}

// places returns the two names a record can be found by: its topic number,
// like "orders#3", and its global position, like "@42". Records found by
// the same name must be the same record.
func places(r timber.Record) [2]string {
	return [2]string{fmt.Sprintf("%s#%d", r.Topic, r.TopicNum), fmt.Sprintf("@%d", r.GlobalPos)}
}

// same reports whether a and b are the same record in every field.
func same(a, b timber.Record) bool {
	return a.GlobalPos == b.GlobalPos && a.Topic == b.Topic && a.TopicNum == b.TopicNum &&
		a.PublisherID == b.PublisherID && a.Seq == b.Seq && bytes.Equal(a.Data, b.Data)
}

// describe formats a record for a violation message.
func describe(r timber.Record) string {
	return fmt.Sprintf("%s#%d@%d (%s/%d %q)", r.Topic, r.TopicNum, r.GlobalPos, r.PublisherID, r.Seq, r.Data)
}
