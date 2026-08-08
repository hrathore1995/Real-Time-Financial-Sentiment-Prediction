// Command aggregator consumes "sentiment-results", maintains a live,
// concurrency-safe rolling sentiment average per ticker in memory, and
// serves it over a small REST API plus an auto-refreshing HTML dashboard.
// A background goroutine owns the Kafka consumer loop and writes to shared
// state; HTTP handlers read that state concurrently -- protected by a
// sync.RWMutex so reads never block each other.
package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"time"

	kafkaclient "financial-sentiment-pipeline/internal/kafka"
	"financial-sentiment-pipeline/internal/models"

	"github.com/segmentio/kafka-go"
)

const (
	maxHistoryPerTicker = 25
	httpAddr            = ":8080"
)

// tickerAggregate holds the rolling sentiment state for a single ticker.
type tickerAggregate struct {
	Ticker      string                    `json:"ticker"`
	AvgScore    float64                   `json:"avg_score"`
	Count       int                       `json:"count"`
	LastUpdated time.Time                 `json:"last_updated"`
	Recent      []models.SentimentResult `json:"recent"`
}

// store is the concurrency-safe in-memory aggregate of sentiment per ticker.
type store struct {
	mu   sync.RWMutex
	data map[string]*tickerAggregate
}

func newStore() *store {
	return &store{data: make(map[string]*tickerAggregate)}
}

func (s *store) apply(res models.SentimentResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ticker := range res.Tickers {
		agg, ok := s.data[ticker]
		if !ok {
			agg = &tickerAggregate{Ticker: ticker}
			s.data[ticker] = agg
		}
		// Prepend so the newest headline is always Recent[0]. This allocates
		// a fresh backing array each time, which keeps snapshot() safe to
		// read without holding the lock for the whole request.
		agg.Recent = append([]models.SentimentResult{res}, agg.Recent...)
		if len(agg.Recent) > maxHistoryPerTicker {
			agg.Recent = agg.Recent[:maxHistoryPerTicker]
		}
		agg.Count++

		var sum float64
		for _, r := range agg.Recent {
			sum += signedScore(r)
		}
		agg.AvgScore = sum / float64(len(agg.Recent))
		agg.LastUpdated = res.ProcessedAt
	}
}

// signedScore turns a label+confidence pair from the classifier into a
// single -1..1 signal so positive and negative articles can be averaged
// together meaningfully.
func signedScore(r models.SentimentResult) float64 {
	if r.SentimentLabel == "NEGATIVE" {
		return -r.SentimentScore
	}
	return r.SentimentScore
}

func (s *store) snapshot() []tickerAggregate {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]tickerAggregate, 0, len(s.data))
	for _, agg := range s.data {
		out = append(out, *agg)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].LastUpdated.After(out[j].LastUpdated) })
	return out
}

func main() {
	brokers := getBrokers()
	reader := kafkaclient.NewReader(brokers, "sentiment-results", "aggregator-group")
	defer reader.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st := newStore()

	go consumeLoop(ctx, reader, st)

	mux := http.NewServeMux()
	mux.HandleFunc("/", handleDashboard)
	mux.HandleFunc("/api/tickers", handleAPI(st))

	server := &http.Server{Addr: httpAddr, Handler: mux}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()

	log.Printf("aggregator serving dashboard on http://localhost%s", httpAddr)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("server error: %v", err)
	}
}

func consumeLoop(ctx context.Context, reader *kafka.Reader, st *store) {
	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("fetch error: %v", err)
			continue
		}
		var res models.SentimentResult
		if err := json.Unmarshal(msg.Value, &res); err != nil {
			log.Printf("unmarshal error: %v", err)
			_ = reader.CommitMessages(ctx, msg)
			continue
		}
		st.apply(res)
		_ = reader.CommitMessages(ctx, msg)
	}
}

func handleAPI(st *store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(st.snapshot())
	}
}

func handleDashboard(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html")
	_, _ = w.Write([]byte(dashboardHTML))
}

func getBrokers() []string {
	if v := os.Getenv("KAFKA_BROKERS"); v != "" {
		return []string{v}
	}
	return []string{"localhost:9092"}
}
