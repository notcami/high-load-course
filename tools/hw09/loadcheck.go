// Run alongside the shop on loopback to measure payment intake independently of order creation.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const total = 200000
const rate = 1000
const shop = "http://127.0.0.1:18081"

type Item struct {
	TransactionId, PaymentId string
	Amount                   int
}
type Reply struct {
	TransactionId string `json:"transactionId"`
	PaymentId     string `json:"paymentId"`
	Result        bool   `json:"result"`
}
type Sample struct {
	Elapsed                             float64
	Launched, Acked, Received, Finished int64
}
type Row struct {
	payment, ack  string
	deadline, end int64
}

var rows = make([]Row, total+1)
var mutex sync.Mutex
var sent, acked, received, finished, errors, duplicates atomic.Int64
var lastLaunch, firstArrival, lastArrival, lastAck atomic.Int64
var active, maxActive, calls atomic.Int64
var paymentClient = localClient(512)
var orderClient = localClient(48)
var warming atomic.Bool
var warmProcessed atomic.Int64

func localClient(connections int) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			MaxConnsPerHost: connections, MaxIdleConns: connections, MaxIdleConnsPerHost: connections,
			IdleConnTimeout: time.Minute,
		},
		Timeout: 55 * time.Second,
	}
}

func request(method, path string, body []byte, result any) error {
	req, err := http.NewRequest(method, shop+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	client := paymentClient
	if strings.HasPrefix(path, "/orders?") {
		client = orderClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		io.Copy(io.Discard, resp.Body)
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, result)
}

func provider(w http.ResponseWriter, r *http.Request) {
	if r.Method != "PUT" {
		http.Error(w, "expected PUT", 405)
		return
	}
	var batch struct {
		ServiceName, AccountName string
		Requests                 []Item
	}
	if json.NewDecoder(r.Body).Decode(&batch) != nil || batch.AccountName != "acc-12" || batch.ServiceName != "case9-benchmark" || len(batch.Requests) == 0 {
		http.Error(w, "invalid batch", 400)
		return
	}
	if warming.Load() {
		replies := make([]Reply, 0, len(batch.Requests))
		for _, item := range batch.Requests {
			replies = append(replies, Reply{item.TransactionId, item.PaymentId, true})
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"responses": replies})
		warmProcessed.Add(int64(len(batch.Requests)))
		return
	}
	arrival := time.Now()
	size := int64(len(batch.Requests))
	sequence := calls.Add(1)
	mutex.Lock()
	for _, item := range batch.Requests {
		if item.Amount < 1 || item.Amount > total || item.TransactionId == "" || item.PaymentId == "" {
			mutex.Unlock()
			http.Error(w, "invalid item", 400)
			return
		}
		row := &rows[item.Amount]
		if row.payment != "" {
			duplicates.Add(1)
		}
		row.payment = item.PaymentId
	}
	mutex.Unlock()
	firstArrival.CompareAndSwap(0, arrival.UnixNano())
	received.Add(size)
	lastArrival.Store(arrival.UnixNano())
	inflight := active.Add(size)
	for prev := maxActive.Load(); inflight > prev && !maxActive.CompareAndSwap(prev, inflight); prev = maxActive.Load() {
	}
	// Mean ten seconds. Every batch receives a deterministic delay between zero and twenty seconds.
	time.Sleep(time.Duration((sequence*7919)%20001) * time.Millisecond)
	at := time.Now().UnixMilli()
	replies := make([]Reply, 0, len(batch.Requests))
	mutex.Lock()
	for _, item := range batch.Requests {
		rows[item.Amount].end = at
		replies = append(replies, Reply{item.TransactionId, item.PaymentId, true})
	}
	mutex.Unlock()
	active.Add(-size)
	finished.Add(size)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"responses": replies})
}

func main() {
	warming.Store(true)
	http.HandleFunc("/external/accounts", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `[{"serviceName":"case9-benchmark","accountName":"acc-12","parallelRequests":20000,"rateLimitPerSec":1100,"price":30,"averageProcessingTime":"PT10S"}]`)
	})
	http.HandleFunc("/external/process/bulk", provider)
	go func() { log.Fatal(http.ListenAndServe("127.0.0.1:19090", nil)) }()
	for end := time.Now().Add(3 * time.Minute); ; time.Sleep(time.Second) {
		var health struct{ Status string }
		if request("GET", "/actuator/health", nil, &health) == nil && health.Status == "UP" {
			break
		}
		if time.Now().After(end) {
			log.Fatal("shop did not become ready")
		}
	}
	var user struct{ Id string }
	if err := request("POST", "/users", []byte(`{"name":"case9","password":"local"}`), &user); err != nil {
		log.Fatal(err)
	}
	warmUp(user.Id)
	measure(prepareOrders(user.Id))
}

func warmUp(userID string) {
	var warm sync.WaitGroup
	for i := 0; i < 4000; i++ {
		warm.Add(1)
		go func() {
			defer warm.Done()
			var order struct{ Id string }
			if err := request("POST", "/orders?userId="+userID+"&price=1", nil, &order); err != nil {
				log.Fatal(err)
			}
			var ack struct{ TransactionId string }
			if err := request("POST", "/orders/"+order.Id+"/payment?deadline="+strconv.FormatInt(time.Now().Add(50*time.Second).UnixMilli(), 10), nil, &ack); err != nil {
				log.Fatal(err)
			}
		}()
		time.Sleep(2 * time.Millisecond)
	}
	warm.Wait()
	for until := time.Now().Add(15 * time.Second); warmProcessed.Load() != 4000; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(until) {
			log.Fatal("warm-up did not finish")
		}
	}
}

func prepareOrders(userID string) []string {
	fmt.Println("Preparing orders")
	orderIDs := make([]string, total+1)
	var next atomic.Int64
	var creators sync.WaitGroup
	for n := 0; n < 32; n++ {
		creators.Add(1)
		go func() {
			defer creators.Done()
			for {
				i := int(next.Add(1))
				if i > total {
					return
				}
				var order struct{ Id string }
				if err := request("POST", "/orders?userId="+userID+"&price="+strconv.Itoa(i), nil, &order); err != nil {
					log.Fatal(err)
				}
				orderIDs[i] = order.Id
			}
		}()
	}
	creators.Wait()
	return orderIDs
}

func measure(orderIDs []string) {
	fmt.Println("Beginning fixed-rate payment traffic")
	warming.Store(false)
	start := time.Now()
	samples := make(chan []Sample)
	stop := make(chan struct{})
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		var list []Sample
		for {
			select {
			case <-ticker.C:
				row := Sample{time.Since(start).Seconds(), sent.Load(), acked.Load(), received.Load(), finished.Load()}
				list = append(list, row)
				fmt.Printf("%+v errors=%d\n", row, errors.Load())
			case <-stop:
				samples <- list
				return
			}
		}
	}()
	var group sync.WaitGroup
	for i := 1; i <= total; i++ {
		due := start.Add(time.Duration(i-1) * time.Second / rate)
		time.Sleep(time.Until(due))
		group.Add(1)
		sent.Add(1)
		lastLaunch.Store(time.Now().UnixNano())
		go func(i int, deadline int64) {
			defer group.Done()
			var ack struct{ TransactionId string }
			err := request("POST", "/orders/"+orderIDs[i]+"/payment?deadline="+strconv.FormatInt(deadline, 10), nil, &ack)
			if err != nil || ack.TransactionId == "" {
				if errors.Add(1) <= 3 {
					fmt.Println("request failed", err)
				}
				return
			}
			mutex.Lock()
			rows[i].ack = ack.TransactionId
			rows[i].deadline = deadline
			mutex.Unlock()
			acked.Add(1)
			lastAck.Store(time.Now().UnixNano())
		}(i, due.Add(50*time.Second).UnixMilli())
	}
	group.Wait()
	for end := time.Now().Add(65 * time.Second); finished.Load() < acked.Load() && time.Now().Before(end); {
		time.Sleep(time.Second)
	}
	close(stop)
	series := <-samples
	var matches, ontime int
	payments := make(map[string]struct{}, total)
	mutex.Lock()
	for i := 1; i <= total; i++ {
		row := rows[i]
		if row.ack != "" && row.ack == row.payment {
			matches++
			payments[row.payment] = struct{}{}
			if row.end > 0 && row.end < row.deadline {
				ontime++
			}
		}
	}
	mutex.Unlock()
	report := map[string]any{
		"startedAt":                   start.UTC().Format(time.RFC3339Nano),
		"warmupPayments":              4000,
		"precreatedOrders":            total,
		"firstProviderArrivalSeconds": float64(firstArrival.Load()-start.UnixNano()) / 1e9,
		"lastAcknowledgementSeconds":  float64(lastAck.Load()-start.UnixNano()) / 1e9,
		"ratePerSecond":               rate,
		"testCount":                   total,
		"processingTimeMillis":        50000,
		"launchSeconds":               float64(lastLaunch.Load()-start.UnixNano()) / 1e9,
		"lastProviderArrivalSeconds":  float64(lastArrival.Load()-start.UnixNano()) / 1e9,
		"sent":                        sent.Load(),
		"http200":                     acked.Load(),
		"errors":                      errors.Load(),
		"forwarded":                   received.Load(),
		"providerFinished":            finished.Load(),
		"duplicateItems":              duplicates.Load(),
		"matchedIdsAndAmounts":        matches,
		"uniquePayments":              len(payments),
		"withinDeadline":              ontime,
		"maxInFlightPayments":         maxActive.Load(),
		"httpBatches":                 calls.Load(),
		"series":                      series,
	}
	encoded, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile("payment-rate-result.json", encoded, 0644); err != nil {
		log.Fatal(err)
	}
	delete(report, "series")
	fmt.Println(report)
	if errors.Load() != 0 || duplicates.Load() != 0 || len(payments) != total || ontime != total {
		os.Exit(1)
	}
}
