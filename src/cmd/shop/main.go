// Command shop runs the demo's backend: the online shop's services as one
// process on top of a running Timber cluster, plus the HTTP API and static
// files for the React dashboard.
//
// The checkout endpoint publishes orders. A payment loop reads orders,
// charges (simulated) and publishes payments. A shipping loop reads
// payments and publishes shipments. Each loop saves its reader positions,
// so killing and restarting the process resumes where it stopped. The
// dashboard subscribes to /api/events (SSE) and polls /api/stats, and
// /api/replay replays the payments topic from #0 with duplicate charges
// removed, which is the demo's end-of-run proof.
//
//	shop -brokers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 \
//	     -web ./web/dist -rate 2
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
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"p3/client"
	"p3/timber"
)

// order is the payload on the orders topic, and the fields payments and
// shipments carry along with it.
type order struct {
	OrderID     string `json:"orderId"`
	Item        string `json:"item"`
	AmountCents int64  `json:"amountCents"`
}

// stats is the dashboard's counters, plus the cluster facts it shows.
type stats struct {
	Orders    int64 `json:"orders"`
	Payments  int64 `json:"payments"`
	Shipments int64 `json:"shipments"`
	Leader    int   `json:"leader"`
	Brokers   int   `json:"brokers"`
	// Publishing is the checkout's own view of the cluster: false while
	// publishes are failing, which on today's fixed-leader cluster means
	// the leader is down.
	Publishing bool `json:"publishing"`
	// PaymentPos and ShippingPos are the consumers' saved positions: the
	// topic numbers they will read next, which freeze in a crash and
	// resume from the same spot.
	PaymentPos  map[string]uint64 `json:"paymentPos"`
	ShippingPos map[string]uint64 `json:"shippingPos"`
}

// event is one thing that just happened, pushed to the dashboard over SSE.
type event struct {
	Stage       string `json:"stage"` // ordered, paid or shipped
	OrderID     string `json:"orderId"`
	Item        string `json:"item,omitempty"`
	AmountCents int64  `json:"amountCents"`
	At          int64  `json:"at"` // unix milliseconds
	Topic       string `json:"topic"`
	TopicNum    uint64 `json:"topicNum"`
	GlobalPos   uint64 `json:"globalPos"`
}

// shop holds the services and the dashboard's view of them.
type shop struct {
	addrs  []string
	leader int
	state  string

	mu            sync.Mutex
	st            stats
	start         int64 // unix millis at startup; order IDs carry it
	seq           int64
	subs          map[chan event]struct{}
	checkout      *client.Client
	payment       *client.Client
	shipping      *client.Client
	paymentReader *client.Reader
	shipReader    *client.Reader
}

func main() {
	brokers := flag.String("brokers", "127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002", "comma-separated broker addresses")
	addr := flag.String("addr", ":8080", "HTTP listen address")
	web := flag.String("web", "", "dir of dashboard files to serve at /; empty disables")
	rate := flag.Float64("rate", 0, "orders placed per second without the dashboard asking; 0 means only on request")
	leader := flag.Int("leader", 0, "leader index shown on the dashboard (live once take-over lands)")
	state := flag.String("state", "", "dir for the payment and shipping positions files; empty means never saved")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	addrs := strings.Split(*brokers, ",")
	s := newShop(addrs, *leader, *state)
	defer s.close()

	if *rate > 0 {
		go s.autoStream(ctx, *rate)
	}
	if err := s.runLoops(ctx); err != nil {
		log.Fatalf("shop: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/order", s.handleOrder)
	mux.HandleFunc("GET /api/stats", s.handleStats)
	mux.HandleFunc("GET /api/events", s.handleEvents)
	mux.HandleFunc("GET /api/replay", s.handleReplay)
	if *web != "" {
		mux.Handle("/", http.FileServer(http.Dir(*web)))
	}

	srv := &http.Server{Addr: *addr, Handler: mux}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		srv.Shutdown(shutdownCtx)
	}()
	log.Printf("shop: serving %s (web: %s)", *addr, *web)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("shop: %v", err)
	}
}

// newShop opens one Timber client per service, so each stage's records
// carry its own publisher ID.
func newShop(addrs []string, leader int, state string) *shop {
	open := func(name string) *client.Client {
		c, err := client.New(addrs, client.Options{})
		if err != nil {
			log.Fatalf("shop: %s: %v", name, err)
		}
		return c
	}
	return &shop{
		addrs:    addrs,
		leader:   leader,
		state:    state,
		start:    time.Now().UnixMilli(),
		subs:     map[chan event]struct{}{},
		checkout: open("checkout"),
		payment:  open("payment"),
		shipping: open("shipping"),
	}
}

func (s *shop) close() {
	s.checkout.Close()
	s.payment.Close()
	s.shipping.Close()
}

// runLoops starts the payment and shipping services, which stop with ctx.
func (s *shop) runLoops(ctx context.Context) error {
	pr, path, err := s.reader(s.payment, "orders", "payment")
	if err != nil {
		return err
	}
	sr, spath, err := s.reader(s.shipping, "payments", "shipping")
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.paymentReader, s.shipReader = pr, sr
	s.mu.Unlock()
	go s.chargeLoop(ctx, pr, path)
	go s.shipLoop(ctx, sr, spath)
	return nil
}

// reader opens a reader that resumes from its positions file when there is
// one, so a restarted service starts where it stopped.
func (s *shop) reader(c *client.Client, topic, name string) (*client.Reader, string, error) {
	path := ""
	if s.state != "" {
		path = filepath.Join(s.state, name+"-positions.json")
		if r, err := c.Resume(path); err == nil {
			log.Printf("shop: %s resumed its position", name)
			return r, path, nil
		}
		if err := os.MkdirAll(s.state, 0o755); err != nil {
			return nil, "", err
		}
	}
	return c.NewReader(map[string]uint64{topic: 0}), path, nil
}

// chargeLoop reads orders, charges (a short sleep) and publishes payments.
// Nothing kills the loop but the shop shutting down: a failed read (the
// leader is down) or a failed publish retries after a second. A batch is
// retried whole — Next already moved past it, so re-reading would skip
// it — and a record that published before the failure publishes again,
// the duplicate the replay's dedupe removes. The position is saved only
// after a clean batch, so a crash between publish and save replays the
// charge the same way.
func (s *shop) chargeLoop(ctx context.Context, r *client.Reader, path string) {
	down := false
	for ctx.Err() == nil {
		recs, err := r.Next(ctx)
		if err != nil {
			s.stall(&down, "payment")
			time.Sleep(time.Second)
			continue
		}
		for !s.chargeBatch(ctx, recs, &down) && ctx.Err() == nil {
			time.Sleep(time.Second)
		}
		down = false
		s.save(r, path, "payment")
	}
}

func (s *shop) chargeBatch(ctx context.Context, recs []timber.Record, down *bool) bool {
	for _, rec := range recs {
		var o order
		if json.Unmarshal(rec.Data, &o) != nil || o.OrderID == "" {
			continue
		}
		time.Sleep(150 * time.Millisecond) // the charge
		b, _ := json.Marshal(o)
		ack, err := s.payment.Publish(ctx, "payments", b)
		if err != nil {
			s.stall(down, "payment")
			return false
		}
		s.count("payments", o, ack)
	}
	return true
}

// shipLoop reads payments and publishes shipments, with the same retry
// rules as chargeLoop.
func (s *shop) shipLoop(ctx context.Context, r *client.Reader, path string) {
	down := false
	for ctx.Err() == nil {
		recs, err := r.Next(ctx)
		if err != nil {
			s.stall(&down, "shipping")
			time.Sleep(time.Second)
			continue
		}
		for !s.shipBatch(ctx, recs, &down) && ctx.Err() == nil {
			time.Sleep(time.Second)
		}
		down = false
		s.save(r, path, "shipping")
	}
}

func (s *shop) shipBatch(ctx context.Context, recs []timber.Record, down *bool) bool {
	for _, rec := range recs {
		var o order
		if json.Unmarshal(rec.Data, &o) != nil || o.OrderID == "" {
			continue
		}
		b, _ := json.Marshal(order{OrderID: o.OrderID, Item: o.Item})
		ack, err := s.shipping.Publish(ctx, "shipments", b)
		if err != nil {
			s.stall(down, "shipping")
			return false
		}
		s.count("shipments", o, ack)
	}
	return true
}

// stall logs the start of a publish outage once per loop, so a dead leader
// floods neither the log nor the terminal.
func (s *shop) stall(down *bool, who string) {
	if !*down {
		*down = true
		log.Printf("shop: %s: publishes failing; retrying", who)
	}
}

func (s *shop) save(r *client.Reader, path, name string) {
	if path == "" {
		return
	}
	if err := r.SavePosition(path); err != nil {
		log.Printf("shop: %s: %v", name, err)
	}
}

// autoStream places an order every 1/rate seconds until ctx is done, so
// demo.sh can stream orders without the dashboard asking. A failed
// publish waits and retries, so streaming resumes on its own when the
// cluster recovers.
func (s *shop) autoStream(ctx context.Context, rate float64) {
	items := []order{
		{Item: "latte", AmountCents: 450},
		{Item: "espresso", AmountCents: 300},
		{Item: "croissant", AmountCents: 380},
	}
	d := time.Duration(float64(time.Second) / rate)
	i := 0
	down := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(d):
		}
		if _, err := s.place(ctx, items[i%len(items)]); err != nil {
			s.stall(&down, "checkout")
			continue
		}
		down = false
		i++
	}
}

// place publishes one order and records the event. The client retries
// inside Publish, so a crash mid-send can store one order ID twice — the
// replay is what proves the final numbers survive that. The ID carries the
// process's start time, so a restarted shop (or a second one) never
// reissues another's IDs.
func (s *shop) place(ctx context.Context, o order) (order, error) {
	s.mu.Lock()
	s.seq++
	o.OrderID = fmt.Sprintf("o-%d-%d", s.start, s.seq)
	s.mu.Unlock()
	b, err := json.Marshal(o)
	if err != nil {
		return o, err
	}
	ack, err := s.checkout.Publish(ctx, "orders", b)
	s.mu.Lock()
	s.st.Publishing = err == nil
	s.mu.Unlock()
	if err != nil {
		return o, err
	}
	s.count("orders", o, ack)
	return o, nil
}

// count bumps one stage's counter and pushes the event to the dashboard.
func (s *shop) count(stage string, o order, ack timber.PublishAck) {
	ev := event{
		Stage: stage, OrderID: o.OrderID, Item: o.Item,
		AmountCents: o.AmountCents, At: time.Now().UnixMilli(),
		Topic: ack.Topic, TopicNum: ack.TopicNum, GlobalPos: ack.GlobalPos,
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch stage {
	case "orders":
		s.st.Orders++
	case "payments":
		s.st.Payments++
	case "shipments":
		s.st.Shipments++
	}
	for ch := range s.subs {
		select {
		case ch <- ev:
		default: // a slow dashboard misses events rather than slows the shop
		}
	}
}

func (s *shop) handleOrder(w http.ResponseWriter, req *http.Request) {
	var o order
	if err := json.NewDecoder(req.Body).Decode(&o); err != nil || o.Item == "" {
		http.Error(w, `want {"item": ..., "amountCents": n}`, http.StatusBadRequest)
		return
	}
	if o.AmountCents == 0 {
		o.AmountCents = 250
	}
	o, err := s.place(req.Context(), o)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(o)
}

func (s *shop) handleStats(w http.ResponseWriter, req *http.Request) {
	s.mu.Lock()
	st := s.st
	payReader, shipReader := s.paymentReader, s.shipReader
	s.mu.Unlock()
	st.Leader = s.leader
	st.Brokers = len(s.addrs)
	if payReader != nil {
		st.PaymentPos = payReader.Positions()
	}
	if shipReader != nil {
		st.ShippingPos = shipReader.Positions()
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(st)
}

// handleEvents streams every shop event as server-sent events.
func (s *shop) handleEvents(w http.ResponseWriter, req *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	ch := make(chan event, 32)
	s.mu.Lock()
	s.subs[ch] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.subs, ch)
		s.mu.Unlock()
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

// handleReplay replays the payments topic from #0 and reports one charge
// per order: retries and resends can store a payment twice, and the
// replay's revenue must count it once.
func (s *shop) handleReplay(w http.ResponseWriter, req *http.Request) {
	s.mu.Lock()
	want := s.st.Payments
	s.mu.Unlock()
	c, err := client.New(s.addrs, client.Options{})
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer c.Close()
	r := c.NewReader(map[string]uint64{"payments": 0})
	defer r.Close()

	deadline := time.Now().Add(5 * time.Second)
	var raw [][]byte
	for int64(len(raw)) < want && time.Now().Before(deadline) {
		rctx, cancel := context.WithTimeout(req.Context(), time.Second)
		recs, err := r.Next(rctx)
		cancel()
		if err != nil {
			break
		}
		for _, rec := range recs {
			raw = append(raw, rec.Data)
		}
	}
	unique, revenue := dedupe(raw)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]int64{
		"paymentsSeen": int64(len(raw)),
		"uniqueOrders": unique,
		"revenueCents": revenue,
	})
}

// dedupe collapses a payments replay to the first charge per order.
func dedupe(raw [][]byte) (unique int64, revenueCents int64) {
	seen := map[string]bool{}
	for _, b := range raw {
		var o order
		if json.Unmarshal(b, &o) != nil || o.OrderID == "" || seen[o.OrderID] {
			continue
		}
		seen[o.OrderID] = true
		unique++
		revenueCents += o.AmountCents
	}
	return unique, revenueCents
}
