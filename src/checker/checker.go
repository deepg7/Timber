// Package checker checks a test run against Timber's specification. It
// takes the run's history (what every client did) and each broker's log at
// the end of the run, and reports every way they break a property.
//
// Check covers seven properties: agreement, order without gaps,
// durability, no vanishing records, real-time order, no invented records,
// and resume without gaps. CheckProgress covers the two time limits on
// progress: how soon readers get new records, and how soon publishes are
// acknowledged again after the leader fails.
package checker

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"sort"
	"time"

	"p3/history"
	"p3/timber"
)

// Violation is one way a run broke the specification.
type Violation struct {
	// Property is one of "agreement", "order", "durability", "no vanishing
	// records", "real-time order", "no invented records", "resume without
	// gaps", "delivery time" or "recovery time".
	Property string
	Detail   string
}

func (v Violation) String() string { return v.Property + ": " + v.Detail }

// Check returns every violation of the seven properties in a run.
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
	vs = append(vs, checkVanishing(events, logs)...)
	vs = append(vs, checkRealTime(events, logs)...)
	vs = append(vs, checkInvented(events, logs)...)
	vs = append(vs, checkResume(events)...)
	return vs
}

// Limits are the time limits CheckProgress holds a run to. A zero field
// skips its check.
type Limits struct {
	// Delivery bounds the 99th percentile of the time from a record's
	// acknowledgement until each reader reading its topic receives it.
	// A record's measurement is left out if any fault touches the time
	// from its acknowledgement to its delivery, or to the end of the run
	// when it was never received. It only makes sense for a run at a
	// steady, moderate load.
	Delivery time.Duration

	// Recovery bounds the time from the leader being killed or frozen
	// until the next publish is acknowledged. If the controller was down
	// in that time, it counts from the controller's return instead.
	Recovery time.Duration
}

// CheckProgress returns every way a run broke the time limits in l.
// events must include the harness's fault events.
func CheckProgress(events []history.Event, l Limits) []Violation {
	faults := faultWindows(events)
	var vs []Violation
	if l.Delivery > 0 {
		vs = append(vs, checkDelivery(events, l.Delivery, faults)...)
	}
	if l.Recovery > 0 {
		vs = append(vs, checkRecovery(events, l.Recovery, faults)...)
	}
	return vs
}

// epochTopic is the topic of the record a new leader writes when it takes
// over. No client publishes to it.
const epochTopic = "__epoch__"

// pubID names one publish: the record a publisher sent with this Seq.
type pubID struct {
	publisher string
	seq       uint64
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

// checkVanishing checks no vanishing records: every record a reader
// received is still at its global position in every broker's final log.
// Agreement already checks that everyone who sees a position sees the
// same record there, so this only has to find a log that lost it.
func checkVanishing(events []history.Event, logs [][]timber.Record) []Violation {
	var vs []Violation
	checked := map[uint64]bool{} // global positions already checked
	for _, e := range events {
		if e.Op != history.Read || e.Phase != history.OK {
			continue
		}
		for _, r := range e.Records {
			if checked[r.GlobalPos] {
				continue
			}
			checked[r.GlobalPos] = true
			for i, log := range logs {
				if r.GlobalPos >= uint64(len(log)) {
					vs = append(vs, Violation{"no vanishing records", fmt.Sprintf("%s read %s, but broker %d's final log has only %d records",
						e.Proc, describe(r), i, len(log))})
				}
			}
		}
	}
	return vs
}

// checkRealTime checks real-time order, across all publishers: if one
// publish was acknowledged before another was invoked, every copy of the
// later record is at a higher global position than the earlier one, and
// at a higher topic number if they share a topic. Copies are found in
// acknowledgements, reads and the final logs.
//
// The history is in time order, so one pass keeps the highest position
// acknowledged so far, overall and in each topic. Each publish takes the
// values at its Invoke as the bounds every copy of its record must pass.
func checkRealTime(events []history.Event, logs [][]timber.Record) []Violation {
	type bounds struct {
		overall, inTopic *timber.Record // nil if nothing was acknowledged yet
	}
	var highest *timber.Record               // acknowledged at the highest global position
	highestIn := map[string]*timber.Record{} // per topic, at the highest topic number
	before := map[pubID]bounds{}
	copies := map[pubID]map[uint64]timber.Record{} // by global position

	addCopy := func(r timber.Record) {
		k := pubID{r.PublisherID, r.Seq}
		if copies[k] == nil {
			copies[k] = map[uint64]timber.Record{}
		}
		copies[k][r.GlobalPos] = r
	}

	for _, e := range events {
		switch {
		case e.Op == history.Publish && e.Phase == history.Invoke:
			k := pubID{e.PublisherID, e.Seq}
			if _, ok := before[k]; !ok {
				before[k] = bounds{highest, highestIn[e.Topic]}
			}
		case e.Op == history.Publish && e.Phase == history.OK:
			r := e.PublishedRecord()
			addCopy(r)
			if highest == nil || r.GlobalPos > highest.GlobalPos {
				highest = &r
			}
			if h := highestIn[r.Topic]; h == nil || r.TopicNum > h.TopicNum {
				highestIn[r.Topic] = &r
			}
		case e.Op == history.Read && e.Phase == history.OK:
			for _, r := range e.Records {
				addCopy(r)
			}
		}
	}
	for _, log := range logs {
		for _, r := range log {
			addCopy(r)
		}
	}

	var vs []Violation
	for k, b := range before {
		for _, c := range copies[k] {
			if a := b.overall; a != nil && c.GlobalPos <= a.GlobalPos {
				vs = append(vs, Violation{"real-time order", fmt.Sprintf("%s was invoked after %s was acknowledged, but is at a lower or equal global position",
					describe(c), describe(*a))})
			}
			if a := b.inTopic; a != nil && c.Topic == a.Topic && c.TopicNum <= a.TopicNum {
				vs = append(vs, Violation{"real-time order", fmt.Sprintf("%s was invoked after %s was acknowledged, but has a lower or equal topic number",
					describe(c), describe(*a))})
			}
		}
	}
	return vs
}

// checkInvented checks no invented records: every record in a broker's
// final log is one a client published, with the topic and data it sent,
// and a log holds a second copy of a record only if the history shows
// the client sent it again.
func checkInvented(events []history.Event, logs [][]timber.Record) []Violation {
	sent := map[pubID]history.Event{} // each publish's Invoke
	resent := map[pubID]bool{}
	for _, e := range events {
		if e.Op != history.Publish {
			continue
		}
		k := pubID{e.PublisherID, e.Seq}
		switch e.Phase {
		case history.Invoke:
			sent[k] = e
		case history.Resend:
			resent[k] = true
		}
	}

	var vs []Violation
	for i, log := range logs {
		stored := map[pubID]int{}
		for _, r := range log {
			if r.Topic == epochTopic {
				continue
			}
			k := pubID{r.PublisherID, r.Seq}
			e, ok := sent[k]
			if !ok || e.Topic != r.Topic || !bytes.Equal(e.Data, r.Data) {
				vs = append(vs, Violation{"no invented records", fmt.Sprintf("broker %d holds %s, which no client published",
					i, describe(r))})
				continue
			}
			stored[k]++
			if stored[k] == 2 && !resent[k] {
				vs = append(vs, Violation{"no invented records", fmt.Sprintf("broker %d holds a second copy, %s, of a record that was never resent",
					i, describe(r))})
			}
		}
	}
	return vs
}

// checkResume checks resume without gaps: a reader that restarts loads
// exactly the positions it last saved, so it goes on right after the
// records it had saved, skipping none and repeating none before them. The
// order check then holds its reads to those positions. A reader that
// restarts before it ever saved is not checked.
func checkResume(events []history.Event) []Violation {
	var vs []Violation
	saved := map[string]map[string]uint64{} // reader → its last saved positions
	for _, e := range events {
		switch e.Op {
		case history.Save:
			saved[e.Proc] = e.Positions
		case history.Restart:
			if want, ok := saved[e.Proc]; ok && !maps.Equal(e.Positions, want) {
				vs = append(vs, Violation{"resume without gaps", fmt.Sprintf("%s saved %v but resumed from %v",
					e.Proc, want, e.Positions)})
			}
		}
	}
	return vs
}

// window is the time one fault was in effect. end is zero if it was
// never healed.
type window struct {
	kind, target string
	leader       bool
	start, end   time.Time
}

// overlaps reports whether w was in effect at any time from from to to.
func (w window) overlaps(from, to time.Time) bool {
	return w.start.Before(to) && (w.end.IsZero() || w.end.After(from))
}

// faultWindows pairs each fault event with the event that healed it.
func faultWindows(events []history.Event) []window {
	var ws []window
	open := map[[2]string]int{} // kind and target → index in ws, while in effect
	for _, e := range events {
		if e.Op != history.Fault {
			continue
		}
		k := [2]string{e.Kind, e.Target}
		i, inEffect := open[k]
		switch {
		case !e.Healed && !inEffect:
			open[k] = len(ws)
			ws = append(ws, window{kind: e.Kind, target: e.Target, leader: e.Leader, start: e.Time})
		case e.Healed && inEffect:
			ws[i].end = e.Time
			delete(open, k)
		}
	}
	return ws
}

// checkDelivery checks the delivery time limit. A reader is expected to
// receive every acknowledged record in a topic it reads, from the first
// number it asked for on; its delay for a record is the time from the
// acknowledgement to the first read that returned it. A record it never
// received counts with the delay up to the end of the run. A measurement
// is left out when a fault touches the interval it covers, since a fault
// that starts long after the acknowledgement can still hold the delivery.
func checkDelivery(events []history.Event, limit time.Duration, faults []window) []Violation {
	acked := map[uint64]history.Event{}      // global position → its publish's OK event
	from := map[string]map[string]uint64{}   // reader → topic → first number asked for
	got := map[string]map[uint64]time.Time{} // reader → global position → first received
	var end time.Time
	for _, e := range events {
		end = e.Time
		switch {
		case e.Op == history.Publish && e.Phase == history.OK:
			acked[e.GlobalPos] = e
		case e.Op == history.Read && e.Phase == history.Invoke:
			if from[e.Proc] == nil {
				from[e.Proc] = map[string]uint64{}
			}
			for topic, n := range e.Positions {
				if _, ok := from[e.Proc][topic]; !ok {
					from[e.Proc][topic] = n
				}
			}
		case e.Op == history.Read && e.Phase == history.OK:
			if got[e.Proc] == nil {
				got[e.Proc] = map[uint64]time.Time{}
			}
			for _, r := range e.Records {
				if _, ok := got[e.Proc][r.GlobalPos]; !ok {
					got[e.Proc][r.GlobalPos] = e.Time
				}
			}
		}
	}

	var delays []time.Duration
	for reader, start := range from {
		for pos, a := range acked {
			first, reads := start[a.Topic]
			if !reads || a.TopicNum < first {
				continue
			}
			to, ok := got[reader][pos]
			if !ok {
				if end.Sub(a.Time) <= limit {
					continue // the run ended too soon to tell
				}
				to = end // never received: the delay runs to the end of the run
			}
			if slices.ContainsFunc(faults, func(w window) bool { return w.overlaps(a.Time, to) }) {
				continue
			}
			delays = append(delays, to.Sub(a.Time))
		}
	}
	if len(delays) == 0 {
		return nil
	}
	slices.Sort(delays)
	p99 := delays[(len(delays)*99+99)/100-1]
	if p99 <= limit {
		return nil
	}
	return []Violation{{"delivery time", fmt.Sprintf("the 99th percentile of %d deliveries took %v, over the %v limit",
		len(delays), p99, limit)}}
}

// checkRecovery checks the recovery time limit after each time the
// leader was killed or frozen.
func checkRecovery(events []history.Event, limit time.Duration, faults []window) []Violation {
	var acks []time.Time
	var end time.Time
	for _, e := range events {
		end = e.Time
		if e.Op == history.Publish && e.Phase == history.OK {
			acks = append(acks, e.Time)
		}
	}

	var vs []Violation
	for _, w := range faults {
		if !w.leader || (w.kind != "kill" && w.kind != "freeze") {
			continue
		}
		start := w.start
		i := sort.Search(len(acks), func(i int) bool { return acks[i].After(start) })
		next, acked := end, i < len(acks)
		if acked {
			next = acks[i]
		}
		// With the controller down too, no new leader can be named until
		// it is back, so the time counts from its return.
		skip := false
		for _, c := range faults {
			if c.target != "c" || (c.kind != "kill" && c.kind != "freeze") || !c.overlaps(start, next) {
				continue
			}
			if c.end.IsZero() {
				skip = true // never back, so nothing to measure
				break
			}
			if c.end.After(start) {
				start = c.end
			}
		}
		if skip {
			continue
		}
		took := next.Sub(start)
		switch {
		case acked && took > limit:
			vs = append(vs, Violation{"recovery time", fmt.Sprintf("after the %s of leader %s, the next publish was acknowledged %v later, over the %v limit",
				w.kind, w.target, took, limit)})
		case !acked && took > limit:
			vs = append(vs, Violation{"recovery time", fmt.Sprintf("after the %s of leader %s, no publish was acknowledged in the %v left in the run, over the %v limit",
				w.kind, w.target, took, limit)})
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
