// Command router consumes "raw-news", drops anything that doesn't mention a
// tracked ticker, and republishes the rest -- enriched with which tickers
// matched -- to "enriched-news". A small worker pool processes messages
// concurrently, and offsets are only committed after a message has been
// successfully handled (at-least-once delivery).
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	kafkaclient "financial-sentiment-pipeline/internal/kafka"
	"financial-sentiment-pipeline/internal/models"

	"github.com/segmentio/kafka-go"
)

const numWorkers = 4

// tickerKeywords is a small, easily-extended lexicon mapping tickers to the
// words/phrases that indicate an article is about that company. A real
// production version would swap this for an NER model or an entity-linking
// service -- this keyword approach is deliberately simple and fast.
var tickerKeywords = map[string][]string{
	"AAPL":  {"apple", "iphone"},
	"MSFT":  {"microsoft"},
	"GOOGL": {"google", "alphabet"},
	"AMZN":  {"amazon"},
	"NVDA":  {"nvidia"},
	"TSLA":  {"tesla", "elon musk"},
	"META":  {"meta platforms", "facebook"},
	"JPM":   {"jpmorgan", "jp morgan"},
	"NFLX":  {"netflix"},
	"AMD":   {"advanced micro devices", " amd "},
}

func matchTickers(text string) []string {
	lower := " " + strings.ToLower(text) + " "
	var matched []string
	for ticker, keywords := range tickerKeywords {
		for _, kw := range keywords {
			if strings.Contains(lower, kw) {
				matched = append(matched, ticker)
				break
			}
		}
	}
	return matched
}

func main() {
	brokers := getBrokers()
	reader := kafkaclient.NewReader(brokers, "raw-news", "router-group")
	defer reader.Close()
	writer := kafkaclient.NewWriter(brokers, "enriched-news")
	defer writer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	jobs := make(chan kafka.Message, numWorkers*2)

	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go worker(ctx, i, jobs, reader, writer, &wg)
	}

	log.Printf("router starting: %d workers filtering raw-news -> enriched-news", numWorkers)

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Printf("fetch error: %v", err)
			continue
		}
		jobs <- msg
	}

	close(jobs)
	wg.Wait()
	log.Println("router shut down")
}

func worker(ctx context.Context, id int, jobs <-chan kafka.Message, reader *kafka.Reader, writer *kafka.Writer, wg *sync.WaitGroup) {
	defer wg.Done()
	for msg := range jobs {
		var news models.RawNews
		if err := json.Unmarshal(msg.Value, &news); err != nil {
			log.Printf("worker %d: unmarshal error: %v", id, err)
			_ = reader.CommitMessages(ctx, msg)
			continue
		}

		tickers := matchTickers(news.Title)
		if len(tickers) == 0 {
			_ = reader.CommitMessages(ctx, msg)
			continue
		}

		enriched := models.EnrichedNews{RawNews: news, Tickers: tickers}
		payload, err := json.Marshal(enriched)
		if err != nil {
			log.Printf("worker %d: marshal error: %v", id, err)
			continue
		}

		if err := writer.WriteMessages(ctx, kafka.Message{
			Key:   []byte(news.ID),
			Value: payload,
		}); err != nil {
			log.Printf("worker %d: write error: %v", id, err)
			continue
		}

		if err := reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("worker %d: commit error: %v", id, err)
			continue
		}

		log.Printf("worker %d: routed %q -> %v", id, truncate(news.Title, 60), tickers)
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func getBrokers() []string {
	if v := os.Getenv("KAFKA_BROKERS"); v != "" {
		return []string{v}
	}
	return []string{"localhost:9092"}
}
