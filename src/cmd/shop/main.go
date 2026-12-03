// Command shop is the demo's backend: the online shop's services, one
// process per role, talking only through Timber topics.
//
//	shop -role checkout   publishes orders (-rate for the script's stream)
//	shop -role payment    reads orders, charges, publishes payments
//	shop -role shipping   reads payments, publishes shipments
//	shop -role email      reads payments+shipments, merges by global
//	                      position, sends confirmations (simulated)
//	shop -role analytics  replays payments from #0, removes duplicate
//	                      charges by order ID, prints total revenue, exits
//	shop -role dashboard  reads all three topics from #0, serves the React
//	                      dashboard, its SSE feed and POST /api/order
//
// Payment and shipping rebuild the set of order IDs they have handled by
// reading their own output topic at startup, so an order delivered again
// after a crash or a duplicate is never handled twice. Reader positions
// are saved per role and resumed on restart.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"p3/client"
	"p3/faultnet"
	"p3/timber"
)

// order is the payload on orders, and the fields payments and shipments
// carry along.
type order struct {
	OrderID     string `json:"orderId"`
	Item        string `json:"item"`
	AmountCents int64  `json:"amountCents"`
}

// stats is what the dashboard shows: the per-stage counts read from the
// topics themselves, the exactly-once check, and the cluster facts.
type stats struct {
	Orders          int64   `json:"orders"`
	UniqueOrders    int64   `json:"uniqueOrders"` // distinct order IDs
	Payments        int64   `json:"payments"`
	Shipments       int64   `json:"shipments"`
	UniqueCharges   int64   `json:"uniqueCharges"`
	UniqueShipments int64   `json:"uniqueShipments"` // distinct order IDs shipped
	RevenueCents    int64   `json:"revenueCents"`
	Leader          int     `json:"leader"` // live: whoever the controller names, -1 = none
	Epoch           uint64  `json:"epoch"`  // the current epoch from the controller
	Brokers         int     `json:"brokers"`
	LeaderDown      bool    `json:"leaderDown"`   // the dashboard crashed it via the button
	PaymentDown     bool    `json:"paymentDown"`  // same, for the payment service
	CheckoutDown    bool    `json:"checkoutDown"` // the stream has been stopped
	ShippingDown    bool    `json:"shippingDown"` // same, for the shipping service
	Rate            float64 `json:"rate"`         // the stream's orders per second
	LastOrderAt     int64   `json:"lastOrderAt"`  // unix ms, for the stall banner
	AsOf            string  `json:"asOf"`         // last topic number seen, per topic
}

// event is one committed record, pushed to the dashboard over SSE.
type event struct {
	Stage       string `json:"stage"` // orders, payments or shipments
	OrderID     string `json:"orderId"`
	Item        string `json:"item,omitempty"`
	AmountCents int64  `json:"amountCents"`
	At          int64  `json:"at"` // unix milliseconds
	Topic       string `json:"topic"`
	TopicNum    uint64 `json:"topicNum"`
	GlobalPos   uint64 `json:"globalPos"`
}

func main() {
	role := flag.String("role", "", "checkout, payment, shipping, email, analytics or dashboard")
	brokers := flag.String("brokers", "127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002", "comma-separated broker addresses")
	addr := flag.String("addr", ":8080", "dashboard: HTTP listen address")
	web := flag.String("web", "", "dashboard: dir of dashboard files to serve at /")
	rate := flag.Float64("rate", 0, "checkout: orders per second; 0 means only on request")
	scripts := flag.String("scripts", "", "dashboard: scripts dir holding cluster.sh; enables the crash/restart-leader buttons")
	state := flag.String("state", "", "dir for the readers' positions files; empty means never saved")
	flag.Parse()

	if *role == "" {
		flag.Usage()
		os.Exit(2)
	}
	addrs := strings.Split(*brokers, ",")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch *role {
	case "checkout":
		err = runCheckout(ctx, addrs, *rate)
	case "payment":
		err = runPayment(ctx, addrs, *state)
	case "shipping":
		err = runShipping(ctx, addrs, *state)
	case "email":
		err = runEmail(ctx, addrs, *state)
	case "analytics":
		err = runAnalytics(ctx, addrs)
	case "dashboard":
		err = runDashboard(ctx, addrs, *addr, *web, *scripts, *state, *rate)
	default:
		err = fmt.Errorf("unknown role %q", *role)
	}
	if err != nil && ctx.Err() == nil {
		log.Fatalf("shop: %s: %v", *role, err)
	}
}

func open(name string, addrs []string) *client.Client {
	c, err := client.New(addrs, client.Options{})
	if err != nil {
		log.Fatalf("shop: %s: %v", name, err)
	}
	return c
}

// stall logs the start of an outage once per loop, so a dead leader
// floods neither the log nor the terminal.
func stall(down *bool, who string) {
	if !*down {
		*down = true
		log.Printf("shop: %s: publishes failing; retrying", who)
	}
}

// retry sleeps past a failed second while the shop is still up.
func retry(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
	}
}

// positionsPath is where a role saves its reader positions.
func positionsPath(state, role string) string {
	if state == "" {
		return ""
	}
	return filepath.Join(state, role+"-positions.json")
}

// openReader resumes a role's positions file when there is one, otherwise
// it starts the topics at #0.
func openReader(c *client.Client, state, role string, topics ...string) (*client.Reader, string) {
	path := positionsPath(state, role)
	if path != "" {
		if r, err := c.Resume(path); err == nil {
			log.Printf("shop: %s resumed its position", role)
			return r, path
		}
		if err := os.MkdirAll(state, 0o755); err != nil {
			log.Printf("shop: %s cannot save its position: %v", role, err)
		}
	}
	from := map[string]uint64{}
	for _, t := range topics {
		from[t] = 0
	}
	return c.NewReader(from), path
}

// --- checkout ---

// runCheckout publishes orders: one every 1/rate seconds while rate is
// set, plus HTTP POST /api/order when an addr is given.
func runCheckout(ctx context.Context, addrs []string, rate float64) error {
	c := open("checkout", addrs)
	defer c.Close()
	s := &publisher{client: c, start: time.Now().UnixMilli()}

	if rate > 0 {
		items := []order{
			{Item: "latte", AmountCents: 450},
			{Item: "espresso", AmountCents: 300},
			{Item: "croissant", AmountCents: 380},
		}
		d := time.Duration(float64(time.Second) / rate)
		go func() {
			i, down := 0, false
			for ctx.Err() == nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(d):
				}
				if _, err := s.place(ctx, items[i%len(items)]); err != nil {
					stall(&down, "checkout")
					retry(ctx)
					continue
				}
				down = false
				i++
			}
		}()
	}

	<-ctx.Done() // the rate loop runs until the shop shuts down
	return nil
}

// publisher places orders, with IDs that carry the process's start time so
// a restarted checkout never reissues another's IDs.
type publisher struct {
	client *client.Client
	start  int64
	seq    int64
	mu     sync.Mutex
}

func (p *publisher) place(ctx context.Context, o order) (order, error) {
	p.mu.Lock()
	p.seq++
	// Short and readable, but unique per process: the start second in
	// base36, so a restarted checkout never reissues another's IDs.
	o.OrderID = fmt.Sprintf("o-%s-%d", strconv.FormatInt(p.start/1000, 36), p.seq)
	p.mu.Unlock()
	b, err := json.Marshal(o)
	if err != nil {
		return o, err
	}
	if _, err := p.client.Publish(ctx, "orders", b); err != nil {
		return o, err
	}
	return o, nil
}

// --- payment ---

// runPayment reads orders, charges (simulated) and publishes payments. At
// startup it rebuilds the set of orders it has already charged by reading
// payments from #0, so an order delivered again is never charged twice.
func runPayment(ctx context.Context, addrs []string, state string) error {
	c := open("payment", addrs)
	defer c.Close()

	charged := map[string]bool{}
	for _, o := range readAll(ctx, c, "payments") {
		charged[o.OrderID] = true
	}
	log.Printf("shop: payment rebuilt %d charged order(s) from payments", len(charged))

	r, path := openReader(c, state, "payment", "orders")
	defer r.Close()
	down := false
	for ctx.Err() == nil {
		recs, err := r.Next(ctx)
		if err != nil {
			stall(&down, "payment")
			retry(ctx)
			continue
		}
		for !chargeBatch(ctx, c, recs, charged, &down) && ctx.Err() == nil {
			retry(ctx)
		}
		down = false
		save(r, path)
	}
	return nil
}

// chargeBatch charges each order the payment service has not charged yet.
// It returns false when a publish failed, so the caller retries the whole
// batch — an order that published before the failure is already in
// charged and is skipped on the retry.
func chargeBatch(ctx context.Context, c *client.Client, recs []timber.Record, charged map[string]bool, down *bool) bool {
	for _, rec := range recs {
		var o order
		if json.Unmarshal(rec.Data, &o) != nil || o.OrderID == "" || charged[o.OrderID] {
			continue
		}
		time.Sleep(150 * time.Millisecond) // the charge
		b, _ := json.Marshal(o)
		if _, err := c.Publish(ctx, "payments", b); err != nil {
			stall(down, "payment")
			return false
		}
		charged[o.OrderID] = true
		log.Printf("shop: payment charged %s (%s)", o.OrderID, o.Item)
	}
	return true
}

// --- shipping ---

// runShipping reads payments and publishes shipments, skipping orders it
// has already shipped, rebuilt from shipments the same way as payment.
func runShipping(ctx context.Context, addrs []string, state string) error {
	c := open("shipping", addrs)
	defer c.Close()

	shipped := map[string]bool{}
	for _, o := range readAll(ctx, c, "shipments") {
		shipped[o.OrderID] = true
	}
	log.Printf("shop: shipping rebuilt %d shipped order(s) from shipments", len(shipped))

	r, path := openReader(c, state, "shipping", "payments")
	defer r.Close()
	down := false
	for ctx.Err() == nil {
		recs, err := r.Next(ctx)
		if err != nil {
			stall(&down, "shipping")
			retry(ctx)
			continue
		}
		for !shipBatch(ctx, c, recs, shipped, &down) && ctx.Err() == nil {
			retry(ctx)
		}
		down = false
		save(r, path)
	}
	return nil
}

func shipBatch(ctx context.Context, c *client.Client, recs []timber.Record, shipped map[string]bool, down *bool) bool {
	for _, rec := range recs {
		var o order
		if json.Unmarshal(rec.Data, &o) != nil || o.OrderID == "" || shipped[o.OrderID] {
			continue
		}
		b, _ := json.Marshal(o)
		if _, err := c.Publish(ctx, "shipments", b); err != nil {
			stall(down, "shipping")
			return false
		}
		shipped[o.OrderID] = true
	}
	return true
}

// --- email ---

// runEmail reads payments and shipments in one stream — the broker merges
// them by global position — and sends confirmations (simulated), so a
// customer always gets the payment email before the shipping email.
func runEmail(ctx context.Context, addrs []string, state string) error {
	c := open("email", addrs)
	defer c.Close()
	r, path := openReader(c, state, "email", "payments", "shipments")
	defer r.Close()

	sent := map[string]bool{} // per order+topic: which confirmations went out
	for ctx.Err() == nil {
		recs, err := r.Next(ctx)
		if err != nil {
			retry(ctx)
			continue
		}
		// Two passes per batch — payments first — keep payment-before-
		// shipping per order, even when a duplicate breaks the global
		// order or a batch boundary falls between the two records.
		for _, pass := range []string{"payments", "shipments"} {
			for _, rec := range recs {
				if rec.Topic != pass {
					continue
				}
				var o order
				if json.Unmarshal(rec.Data, &o) != nil || o.OrderID == "" {
					continue
				}
				key := o.OrderID + "/" + rec.Topic
				if sent[key] {
					continue
				}
				sent[key] = true
				log.Printf("shop: email sent the %s confirmation for %s", strings.TrimSuffix(rec.Topic, "s"), o.OrderID)
			}
		}
		save(r, path)
	}
	return nil
}

// --- analytics ---

// runAnalytics replays payments from #0, removes duplicate charges by
// order ID, and prints the revenue. It exits when it has caught up.
func runAnalytics(ctx context.Context, addrs []string) error {
	c := open("analytics", addrs)
	defer c.Close()
	raw := readAll(ctx, c, "payments", 15*time.Second)
	unique, revenue := dedupe(raw)
	fmt.Printf("analytics: %d payments stored, %d unique orders, revenue $%.2f\n",
		len(raw), unique, float64(revenue)/100)
	return nil
}

// readAll replays a topic from #0 until it is caught up (an empty long
// poll) or timeout has passed. It is the rebuild side of the exactly-once
// sets and the whole of analytics.
func readAll(ctx context.Context, c *client.Client, topic string, timeout ...time.Duration) []order {
	limit := 5 * time.Second
	if len(timeout) > 0 {
		limit = timeout[0]
	}
	r := c.NewReader(map[string]uint64{topic: 0})
	defer r.Close()
	deadline := time.Now().Add(limit)
	var out []order
	for time.Now().Before(deadline) && ctx.Err() == nil {
		rctx, cancel := context.WithTimeout(ctx, time.Second)
		recs, err := r.Next(rctx)
		cancel()
		if err != nil {
			break
		}
		if len(recs) == 0 {
			break // caught up: the long poll came back empty
		}
		for _, rec := range recs {
			if rec.Topic != topic {
				continue
			}
			var o order
			if json.Unmarshal(rec.Data, &o) == nil && o.OrderID != "" {
				out = append(out, o)
			}
		}
	}
	return out
}

// dedupe collapses a payments replay to the first charge per order.
func dedupe(raw []order) (unique int64, revenueCents int64) {
	seen := map[string]bool{}
	for _, o := range raw {
		if seen[o.OrderID] {
			continue
		}
		seen[o.OrderID] = true
		unique++
		revenueCents += o.AmountCents
	}
	return unique, revenueCents
}

// --- dashboard ---

// runDashboard reads orders, payments and shipments from #0 in one stream
// (the broker merges them by global position) and serves the React
// dashboard, its stats and its SSE feed. The counts come from the topics
// themselves, so they are the whole run's numbers, not one process's.
func runDashboard(ctx context.Context, addrs []string, addr, web string, scripts, state string, rate float64) error {
	c := open("dashboard", addrs)
	defer c.Close()

	d := &dash{
		brokers:     len(addrs),
		scripts:     scripts,
		addrs:       addrs,
		state:       state,
		rate:        rate,
		subs:        map[chan event]struct{}{},
		unique:      map[string]bool{},
		orderedOnce: map[string]bool{},
		shippedOnce: map[string]bool{},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/stats", d.handleStats)
	mux.HandleFunc("GET /api/events", d.handleEvents)
	mux.HandleFunc("GET /api/replay", d.handleReplay(addrs))
	mux.HandleFunc("GET /api/ledger", d.handleLedger(addrs))
	mux.HandleFunc("GET /api/cluster", d.handleCluster)
	mux.HandleFunc("POST /api/broker/{i}/kill", d.handleBroker("kill"))
	mux.HandleFunc("POST /api/broker/{i}/restart", d.handleBroker("restart"))
	mux.HandleFunc("GET /api/logs", d.handleLogs)
	mux.HandleFunc("GET /api/rules", d.handleRulesGet)
	mux.HandleFunc("PUT /api/rules", d.handleRulesPut)
	mux.HandleFunc("GET /api/topic", d.handleTopic)
	mux.HandleFunc("POST /api/order", d.handleOrder(addrs))
	mux.HandleFunc("POST /api/leader/kill", d.handleLeader("kill"))
	mux.HandleFunc("POST /api/leader/restart", d.handleLeader("restart"))
	mux.HandleFunc("POST /api/controller/kill", d.handleController("kill"))
	mux.HandleFunc("POST /api/controller/restart", d.handleController("restart"))
	mux.HandleFunc("POST /api/payment/kill", d.handleRole("payment", "kill"))
	mux.HandleFunc("POST /api/payment/restart", d.handleRole("payment", "restart"))
	mux.HandleFunc("POST /api/checkout/kill", d.handleRole("checkout", "kill"))
	mux.HandleFunc("POST /api/checkout/restart", d.handleRole("checkout", "restart"))
	mux.HandleFunc("POST /api/shipping/kill", d.handleRole("shipping", "kill"))
	mux.HandleFunc("POST /api/shipping/restart", d.handleRole("shipping", "restart"))
	mux.HandleFunc("POST /api/rate", d.handleRate)
	if web != "" {
		mux.Handle("/", http.FileServer(http.Dir(web)))
	}
	errCh := make(chan error, 1)
	go func() { errCh <- listen(ctx, mux, addr) }()

	// The dashboard is just another consumer: every committed record on
	// the three topics updates the counts and the live feed.
	r := c.NewReader(map[string]uint64{"orders": 0, "payments": 0, "shipments": 0})
	defer r.Close()
	for ctx.Err() == nil {
		recs, err := r.Next(ctx)
		if err != nil {
			retry(ctx)
			continue
		}
		for _, rec := range recs {
			d.apply(rec)
		}
	}
	return <-errCh
}

// dash is the dashboard's view of the log.
type dash struct {
	brokers   int
	killedIdx int    // the broker the crash button killed, for its restart
	scripts   string // cluster.sh's dir; crash/restart buttons are off without it
	addrs     []string
	state     string  // the demo's positions dir, reused when relaunching a role
	rate      float64 // orders/s a relaunched checkout streams at

	mu           sync.Mutex
	st           stats
	last         map[string]uint64 // per topic: the last topic number seen
	unique       map[string]bool   // order IDs charged, for exactly-once
	orderedOnce  map[string]bool   // order IDs seen on the orders topic
	shippedOnce  map[string]bool   // order IDs shipped, for the live counts
	leaderDown   bool
	paymentDown  bool
	checkoutDown bool
	shippingDown bool
	subs         map[chan event]struct{}
}

// apply folds one committed record into the counts and pushes the event.
func (d *dash) apply(rec timber.Record) {
	var o order
	if json.Unmarshal(rec.Data, &o) != nil || o.OrderID == "" {
		return
	}
	ev := event{
		Stage: rec.Topic, OrderID: o.OrderID, Item: o.Item,
		AmountCents: o.AmountCents, At: time.Now().UnixMilli(),
		Topic: rec.Topic, TopicNum: rec.TopicNum, GlobalPos: rec.GlobalPos,
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	switch rec.Topic {
	case "orders":
		d.st.Orders++
		if !d.orderedOnce[o.OrderID] {
			d.orderedOnce[o.OrderID] = true
			d.st.UniqueOrders++
		}
		d.st.LastOrderAt = ev.At
	case "payments":
		d.st.Payments++
		if !d.unique[o.OrderID] {
			d.unique[o.OrderID] = true
			d.st.UniqueCharges++
			d.st.RevenueCents += o.AmountCents
		}
	case "shipments":
		d.st.Shipments++
		if !d.shippedOnce[o.OrderID] {
			d.shippedOnce[o.OrderID] = true
			d.st.UniqueShipments++
		}
	}
	if d.last == nil {
		d.last = map[string]uint64{}
	}
	d.last[rec.Topic] = rec.TopicNum
	d.st.AsOf = fmt.Sprintf("orders#%d payments#%d shipments#%d",
		d.last["orders"], d.last["payments"], d.last["shipments"])
	for ch := range d.subs {
		select {
		case ch <- ev:
		default: // a slow dashboard misses events rather than slows the shop
		}
	}
}

func (d *dash) handleStats(w http.ResponseWriter, req *http.Request) {
	d.mu.Lock()
	st := d.st
	d.mu.Unlock()
	st.Brokers = d.brokers
	st.Epoch, st.Leader = controllerState()
	st.LeaderDown = d.leaderDown
	st.PaymentDown = d.paymentDown
	st.CheckoutDown = d.checkoutDown
	st.ShippingDown = d.shippingDown
	st.UniqueOrders = d.st.UniqueOrders
	st.UniqueShipments = d.st.UniqueShipments
	d.mu.Lock()
	st.Rate = d.rate
	d.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(st)
}

// handleEvents streams every committed record as server-sent events.
func (d *dash) handleEvents(w http.ResponseWriter, req *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	ch := make(chan event, 32)
	d.mu.Lock()
	d.subs[ch] = struct{}{}
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		delete(d.subs, ch)
		d.mu.Unlock()
	}()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	fmt.Fprint(w, "retry: 1000\n\n")
	fl.Flush()
	for {
		select {
		case <-req.Context().Done():
			return
		case ev := <-ch:
			b, _ := json.Marshal(ev)
			fmt.Fprintf(w, "data: %s\n\n", b)
			fl.Flush()
		}
	}
}

// ledgerRow is one order's full path through the shop, rebuilt from the
// log for the analytics view.
type ledgerRow struct {
	OrderID     string `json:"orderId"`
	Item        string `json:"item"`
	AmountCents int64  `json:"amountCents"`
	Ordered     bool   `json:"ordered"`
	Paid        bool   `json:"paid"`
	Shipped     bool   `json:"shipped"`
}

// handleLedger replays all three topics from #0 and returns every order
// with the stages it reached, plus the run's totals. It is the analytics
// role's view, served to the dashboard's tab.
func (d *dash) handleLedger(addrs []string) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		c := open("ledger", addrs)
		defer c.Close()
		// One merged reader, one pass: three sequential replays can tear
		// across a leader crash (orders read dead, payments read alive),
		// which shows totals that cannot be.
		r := c.NewReader(map[string]uint64{"orders": 0, "payments": 0, "shipments": 0})
		defer r.Close()
		deadline := time.Now().Add(5 * time.Second)
		var ordered, paid, shipped []order
		for time.Now().Before(deadline) && req.Context().Err() == nil {
			rctx, cancel := context.WithTimeout(req.Context(), time.Second)
			recs, err := r.Next(rctx)
			cancel()
			if err != nil {
				break
			}
			for _, rec := range recs {
				var o order
				if json.Unmarshal(rec.Data, &o) != nil || o.OrderID == "" {
					continue
				}
				switch rec.Topic {
				case "orders":
					ordered = append(ordered, o)
				case "payments":
					paid = append(paid, o)
				case "shipments":
					shipped = append(shipped, o)
				}
			}
		}
		// The pass saw nothing (or nothing before later stages) while the
		// dashboard's own readers hold records: the leader was down. Say
		// so instead of showing impossible or empty totals.
		d.mu.Lock()
		known := d.st.Orders > 0
		d.mu.Unlock()
		incomplete := known && (len(ordered)+len(paid)+len(shipped) == 0 ||
			(len(ordered) == 0 && len(paid)+len(shipped) > 0))

		rows := map[string]*ledgerRow{}
		var ids []string
		touch := func(o order) *ledgerRow {
			r, ok := rows[o.OrderID]
			if !ok {
				r = &ledgerRow{OrderID: o.OrderID}
				rows[o.OrderID] = r
				ids = append(ids, o.OrderID)
			}
			return r
		}
		for _, o := range ordered {
			r := touch(o)
			r.Ordered, r.Item, r.AmountCents = true, o.Item, o.AmountCents
		}
		charged := map[string]bool{}
		var unique, revenue int64
		for _, o := range paid {
			r := touch(o)
			r.Paid = true
			if r.Item == "" {
				r.Item = o.Item
			}
			if r.AmountCents == 0 {
				r.AmountCents = o.AmountCents
			}
			if !charged[o.OrderID] {
				charged[o.OrderID] = true
				unique++
				revenue += o.AmountCents
			}
		}
		shippedOnce := map[string]bool{}
		var shippedUnique int64
		for _, o := range shipped {
			touch(o).Shipped = true
			if !shippedOnce[o.OrderID] {
				shippedOnce[o.OrderID] = true
				shippedUnique++
			}
		}
		out := make([]ledgerRow, 0, len(ids))
		for _, id := range ids {
			out = append(out, *rows[id])
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"rows":       out,
			"incomplete": incomplete,
			"totals": map[string]any{
				"asOf": fmt.Sprintf("orders#%d payments#%d shipments#%d",
					nonNeg(int64(len(ordered)-1)), nonNeg(int64(len(paid)-1)), nonNeg(int64(len(shipped)-1))),
				"orders":        len(ordered),
				"uniqueOrders":  len(rows),
				"charges":       len(paid),
				"uniqueCharges": unique,
				"duplicates":    len(paid) - int(unique),
				"shipments":     len(shipped),
				"uniqueShipped": shippedUnique,
				"shippedCopies": len(shipped) - int(shippedUnique),
				"revenueCents":  revenue,
			},
		})
	}
}

// handleReplay runs the analytics role's replay on demand: payments from
// #0, duplicates removed, revenue computed from the log alone.
func (d *dash) handleReplay(addrs []string) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		c := open("replay", addrs)
		defer c.Close()
		raw := readAll(req.Context(), c, "payments")
		unique, revenue := dedupe(raw)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]int64{
			"paymentsSeen": int64(len(raw)),
			"uniqueOrders": unique,
			"revenueCents": revenue,
		})
	}
}

// handleOrder publishes an order straight from the dashboard, so the
// Place order button works while the checkout role is down.
func (d *dash) handleOrder(addrs []string) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		var o order
		if err := json.NewDecoder(req.Body).Decode(&o); err != nil || o.Item == "" {
			http.Error(w, `want {"item": ..., "amountCents": n}`, http.StatusBadRequest)
			return
		}
		if o.AmountCents == 0 {
			o.AmountCents = 250
		}
		c := open("order", addrs)
		defer c.Close()
		p := &publisher{client: c, start: time.Now().UnixMilli()}
		o, err := p.place(req.Context(), o)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(o)
	}
}

// controllerState reads the controller's saved {Epoch, Leader} from its
// state file, which is the live answer to who leads and in which epoch.
// Leader is -1 when no file exists or nothing is named yet.
func controllerState() (epoch uint64, leader int) {
	leader = -1
	root := os.Getenv("TIMBER_ROOT")
	if root == "" {
		root = "/tmp/timber"
	}
	b, err := os.ReadFile(filepath.Join(root, "c", "controller-state"))
	if err != nil {
		return 0, leader
	}
	var s struct {
		Epoch  uint64 `json:"Epoch"`
		Leader int    `json:"Leader"`
	}
	if json.Unmarshal(b, &s) != nil {
		return 0, leader
	}
	return s.Epoch, s.Leader
}

// logDir is where process output lands: TIMBER_LOG_DIR when the demo
// redirects it, otherwise the root.
func logDir() string {
	if dir := os.Getenv("TIMBER_LOG_DIR"); dir != "" {
		return dir
	}
	return rootDir()
}

// rootDir is TIMBER_ROOT, where cluster.sh keeps pids, logs and rules.
func rootDir() string {
	if root := os.Getenv("TIMBER_ROOT"); root != "" {
		return root
	}
	return "/tmp/timber"
}

// pidAlive reports whether the process a cluster.sh pid file names is
// still running.
func pidAlive(path string) bool {
	b, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		return false
	}
	return syscall.Kill(pid, 0) == nil
}

// handleCluster reports every broker's liveness, who leads and in which
// epoch, and the controller's liveness — the cluster tab's data.
func (d *dash) handleCluster(w http.ResponseWriter, req *http.Request) {
	root := rootDir()
	type row struct {
		I      int  `json:"i"`
		Alive  bool `json:"alive"`
		Leader bool `json:"leader"`
	}
	epoch, leader := controllerState()
	var rows []row
	for i := range d.brokers {
		rows = append(rows, row{I: i, Alive: pidAlive(filepath.Join(root, fmt.Sprintf("b%d.pid", i))), Leader: i == leader})
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"brokers":    rows,
		"controller": pidAlive(filepath.Join(root, "c.pid")),
		"leader":     leader,
		"epoch":      epoch,
	})
}

// handleBroker crashes or restarts any broker through cluster.sh.
func (d *dash) handleBroker(action string) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if d.scripts == "" {
			http.Error(w, "dashboard started without -scripts", http.StatusNotImplemented)
			return
		}
		i, err := strconv.Atoi(req.PathValue("i"))
		if err != nil || i < 0 || i >= d.brokers {
			http.Error(w, "bad broker index", http.StatusBadRequest)
			return
		}
		cmd := exec.Command(filepath.Join(d.scripts, "cluster.sh"), action, strconv.Itoa(i))
		cmd.Env = append(os.Environ(), "TIMBER_ROOT="+rootDir())
		if out, err := cmd.CombinedOutput(); err != nil {
			http.Error(w, fmt.Sprintf("%s: %s", err, string(out)), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	}
}

// handleController crashes or restarts the controller through cluster.sh.
// While it is down a healthy leader keeps serving; a failed leader is not
// replaced until the controller is back. A restart resumes the saved
// epoch and leader without spending a new one.
func (d *dash) handleController(action string) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if d.scripts == "" {
			http.Error(w, "dashboard started without -scripts", http.StatusNotImplemented)
			return
		}
		cmd := exec.Command(filepath.Join(d.scripts, "cluster.sh"), action, "c")
		cmd.Env = append(os.Environ(), "TIMBER_ROOT="+rootDir())
		if out, err := cmd.CombinedOutput(); err != nil {
			http.Error(w, fmt.Sprintf("%s: %s", err, string(out)), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	}
}

// handleLogs tails one process's output file: b<i>, c (the controller) or
// a shop role name.
func (d *dash) handleLogs(w http.ResponseWriter, req *http.Request) {
	target := req.URL.Query().Get("target")
	path := ""
	switch target {
	case "c", "checkout", "payment", "shipping", "email", "dashboard":
		path = filepath.Join(logDir(), target+".out")
	default:
		if n, ok := strings.CutPrefix(target, "b"); ok {
			if i, err := strconv.Atoi(n); err == nil && i >= 0 && i < d.brokers {
				path = filepath.Join(logDir(), fmt.Sprintf("b%d.out", i))
			}
		}
	}
	if path == "" {
		http.Error(w, "unknown target", http.StatusNotFound)
		return
	}
	b, err := os.ReadFile(path)
	if err != nil {
		b = []byte("(no output yet)\n")
	}
	const tail = 12 << 10
	if len(b) > tail {
		b = b[len(b)-tail:]
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Write(b)
}

// handleRulesGet returns the fault rules file the brokers and controller
// reread every 100 ms.
func (d *dash) handleRulesGet(w http.ResponseWriter, req *http.Request) {
	b, err := os.ReadFile(filepath.Join(rootDir(), "rules.json"))
	if err != nil {
		b = []byte("{}")
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

// handleRulesPut replaces the fault rules file after checking it parses
// as rules; the brokers pick it up on their next reread.
func (d *dash) handleRulesPut(w http.ResponseWriter, req *http.Request) {
	var rules map[string]faultnet.RuleJSON
	if err := json.NewDecoder(req.Body).Decode(&rules); err != nil {
		http.Error(w, "want a JSON object of link rules: "+err.Error(), http.StatusBadRequest)
		return
	}
	b, err := json.MarshalIndent(rules, "", "  ")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if err := os.WriteFile(filepath.Join(rootDir(), "rules.json"), b, 0o644); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

// handleTopic replays one topic from #0: every record with its number,
// global position, publisher and payload. It is per-topic viewing over
// the log itself, epoch records included.
func (d *dash) handleTopic(w http.ResponseWriter, req *http.Request) {
	name := req.URL.Query().Get("name")
	switch name {
	case "orders", "payments", "shipments":
	default:
		http.Error(w, "unknown topic", http.StatusNotFound)
		return
	}
	c := open("topic", d.addrs)
	defer c.Close()
	r := c.NewReader(map[string]uint64{name: 0})
	defer r.Close()
	type rec struct {
		Num         uint64 `json:"num"`
		GlobalPos   uint64 `json:"globalPos"`
		PublisherID string `json:"publisherID"`
		Seq         uint64 `json:"seq"`
		Data        string `json:"data"`
	}
	var out []rec
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && req.Context().Err() == nil && len(out) < 500 {
		rctx, cancel := context.WithTimeout(req.Context(), time.Second)
		recs, err := r.Next(rctx)
		cancel()
		if err != nil {
			break
		}
		for _, tr := range recs {
			if tr.Topic != name {
				continue
			}
			data := string(tr.Data)
			if len(data) > 200 {
				data = data[:200] + "…"
			}
			out = append(out, rec{Num: tr.TopicNum, GlobalPos: tr.GlobalPos,
				PublisherID: tr.PublisherID, Seq: tr.Seq, Data: data})
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"name": name, "records": out})
}

// nonNeg clamps a topic's last number for the ledger's as-of line; an
// empty topic reads as 0.
func nonNeg(n int64) int64 {
	if n < 0 {
		return 0
	}
	return n
}

// handleLeader crashes or restarts a broker through cluster.sh. The crash
// targets whoever the controller currently names: with take-over live,
// killing that broker hands the role to another one and publishes resume
// on their own. The restart brings the crashed broker back as a follower.
func (d *dash) handleLeader(action string) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if d.scripts == "" {
			http.Error(w, "dashboard started without -scripts", http.StatusNotImplemented)
			return
		}
		root := os.Getenv("TIMBER_ROOT")
		if root == "" {
			root = "/tmp/timber"
		}
		idx := d.killedIdx
		if action == "kill" {
			_, idx = controllerState()
			if idx < 0 {
				http.Error(w, "the controller has not named a leader yet", http.StatusConflict)
				return
			}
			d.killedIdx = idx
		}
		cmd := exec.Command(filepath.Join(d.scripts, "cluster.sh"), action, strconv.Itoa(idx))
		cmd.Env = append(os.Environ(), "TIMBER_ROOT="+root)
		out, err := cmd.CombinedOutput()
		if err != nil {
			http.Error(w, fmt.Sprintf("%s: %s", err, string(out)), http.StatusInternalServerError)
			return
		}
		d.mu.Lock()
		d.leaderDown = action == "kill"
		d.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	}
}

// handleRole crashes or restarts a shop service the script started: the
// crash SIGKILLs the recorded pid, the restart relaunches the role on the
// same brokers and state dir and records its pid again. Stopping checkout
// is the drain: no new orders, and the services catch up on their own.
func (d *dash) handleRole(role, action string) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		var err error
		if action == "kill" {
			err = d.killRole(role)
		} else {
			err = d.relaunch(role)
		}
		if err != nil {
			http.Error(w, err.Error(), errStatus(err))
			return
		}
		d.mu.Lock()
		switch role {
		case "payment":
			d.paymentDown = action == "kill"
		case "shipping":
			d.shippingDown = action == "kill"
		default:
			d.checkoutDown = action == "kill"
		}
		d.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	}
}

// errStatus picks the HTTP status for a role-control failure: 409 when
// the complaint is about missing state, 500 otherwise.
func errStatus(err error) int {
	if _, ok := errors.AsType[*stateError](err); ok {
		return http.StatusConflict
	}
	return http.StatusInternalServerError
}

// stateError marks failures caused by missing setup, like a pid file
// nothing wrote.
type stateError struct{ msg string }

func (e *stateError) Error() string { return e.msg }

// killRole SIGKILLs a role the script started, by the pid it recorded.
func (d *dash) killRole(role string) error {
	root := rootDir()
	b, err := os.ReadFile(filepath.Join(root, "shop-"+role+".pid"))
	if err != nil {
		return &stateError{"no " + role + " pid file — was it started by demo.sh?"}
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		return err
	}
	return syscall.Kill(pid, syscall.SIGKILL)
}

// relaunch starts a role again on the same brokers and state dir. A
// checkout comes back at the current stream rate.
func (d *dash) relaunch(role string) error {
	root := rootDir()
	args := []string{"-role", role, "-brokers", strings.Join(d.addrs, ",")}
	if d.state != "" {
		args = append(args, "-state", d.state)
	}
	if role == "checkout" && d.rate > 0 {
		args = append(args, "-rate", fmt.Sprintf("%g", d.rate))
	}
	cmd := exec.Command(filepath.Join(root, "bin", "shop"), args...)
	cmd.Env = os.Environ()
	out, outErr := os.OpenFile(filepath.Join(logDir(), role+".out"),
		os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if outErr == nil {
		cmd.Stdout, cmd.Stderr = out, out
	}
	err := cmd.Start()
	if outErr == nil {
		out.Close() // Start duplicated the fd
	}
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(root, "shop-"+role+".pid"),
		[]byte(strconv.Itoa(cmd.Process.Pid)), 0o644); err != nil {
		log.Printf("shop: cannot save %s's pid: %v", role, err)
	}
	log.Printf("shop: dashboard restarted %s as pid %d", role, cmd.Process.Pid)
	return nil
}

// setRate stores a new stream rate and relaunches a running checkout, so
// the slider takes effect without stopping anything. A stopped stream
// just picks the rate up at its next start.
func (d *dash) setRate(rate float64) error {
	if rate < 0.5 || rate > 50 {
		return &stateError{"rate wants to be between 0.5 and 50 orders/s"}
	}
	d.mu.Lock()
	d.rate = rate
	running := !d.checkoutDown
	d.mu.Unlock()
	if !running {
		return nil
	}
	// A rate change relaunches the checkout at the new speed; without
	// the kill first, every change would leave another checkout running.
	if err := d.killRole("checkout"); err != nil {
		return err
	}
	return d.relaunch("checkout")
}

// handleRate is the stream-rate slider's endpoint.
func (d *dash) handleRate(w http.ResponseWriter, req *http.Request) {
	var body struct {
		Rate float64 `json:"rate"`
	}
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
		http.Error(w, `want {"rate": orders-per-second}`, http.StatusBadRequest)
		return
	}
	if err := d.setRate(body.Rate); err != nil {
		http.Error(w, err.Error(), errStatus(err))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]float64{"rate": body.Rate})
}

// --- shared bits ---

func save(r *client.Reader, path string) {
	if path == "" {
		return
	}
	if err := r.SavePosition(path); err != nil {
		log.Printf("shop: save positions: %v", err)
	}
}

// listen serves mux on addr until ctx is done; an empty addr means do not
// serve (a checkout without an addr just runs its loops).
func listen(ctx context.Context, mux *http.ServeMux, addr string) error {
	if addr == "" {
		<-ctx.Done()
		return nil
	}
	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		srv.Shutdown(shutdownCtx)
	}()
	log.Printf("shop: serving %s", addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
