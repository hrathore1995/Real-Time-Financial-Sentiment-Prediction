// Command ingestor polls a set of financial news RSS feeds concurrently,
// deduplicates articles it has already seen, and publishes new ones as
// JSON to the "raw-news" Kafka topic.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	kafkaclient "financial-sentiment-pipeline/internal/kafka"
	"financial-sentiment-pipeline/internal/models"

	"github.com/segmentio/kafka-go"
)

type feedSource struct {
	Name string
	URL  string
}

// feeds is intentionally small and easy to extend -- add another
// {Name, URL} pair to track another source.
var feeds = []feedSource{
	{Name: "MarketWatch", URL: "https://feeds.content.dowjones.io/public/rss/mw_topstories"},
	{Name: "WSJ Markets", URL: "https://feeds.content.dowjones.io/public/rss/RSSMarketsMain"},
}

const pollInterval = 30 * time.Second

// rssFeed/rssItem are a deliberately minimal RSS 2.0 parser -- just enough
// to pull title/link/pubDate out of the feeds above without pulling in a
// third-party dependency for something this small.
type rssFeed struct {
	Channel struct {
		Items []rssItem `xml:"item"`
	} `xml:"channel"`
}

type rssItem struct {
	Title   string `xml:"title"`
	Link    string `xml:"link"`
	PubDate string `xml:"pubDate"`
}

// seenCache is a concurrency-safe set used to dedup articles across poll
// cycles and across the goroutines polling different feeds simultaneously.
type seenCache struct {
	mu   sync.Mutex
	seen map[string]time.Time
}

func newSeenCache() *seenCache {
	return &seenCache{seen: make(map[string]time.Time)}
}

// markIfNew returns true the first time it sees an id, false on every
// subsequent call. It also prunes entries older than 24h so the map
// doesn't grow unbounded on a long-running process.
func (c *seenCache) markIfNew(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.seen[id]; ok {
		return false
	}
	c.seen[id] = time.Now()
	if len(c.seen) > 5000 {
		cutoff := time.Now().Add(-24 * time.Hour)
		for k, t := range c.seen {
			if t.Before(cutoff) {
				delete(c.seen, k)
			}
		}
	}
	return true
}

func main() {
	brokers := getBrokers()
	writer := kafkaclient.NewWriter(brokers, "raw-news")
	defer writer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	seen := newSeenCache()
	httpClient := &http.Client{Timeout: 10 * time.Second}

	log.Printf("ingestor starting: polling %d feeds every %s", len(feeds), pollInterval)

	pollAll(ctx, httpClient, writer, seen)

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("ingestor shutting down")
			return
		case <-ticker.C:
			pollAll(ctx, httpClient, writer, seen)
		}
	}
}

// pollAll fans out to one goroutine per feed so a slow or unresponsive
// source doesn't hold up the others.
func pollAll(ctx context.Context, client *http.Client, writer *kafka.Writer, seen *seenCache) {
	var wg sync.WaitGroup
	for _, f := range feeds {
		wg.Add(1)
		go func(f feedSource) {
			defer wg.Done()
			if err := pollFeed(ctx, client, writer, seen, f); err != nil {
				log.Printf("error polling %s: %v", f.Name, err)
			}
		}(f)
	}
	wg.Wait()
}

func pollFeed(ctx context.Context, client *http.Client, writer *kafka.Writer, seen *seenCache, src feedSource) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, src.URL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "financial-sentiment-pipeline/1.0")

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	var feed rssFeed
	if err := xml.Unmarshal(body, &feed); err != nil {
		return fmt.Errorf("parsing %s: %w", src.Name, err)
	}

	newCount := 0
	for _, item := range feed.Channel.Items {
		id := hashID(item.Link)
		if !seen.markIfNew(id) {
			continue
		}

		published := time.Now()
		if t, err := time.Parse(time.RFC1123Z, item.PubDate); err == nil {
			published = t
		}

		news := models.RawNews{
			ID:        id,
			Title:     item.Title,
			Link:      item.Link,
			Source:    src.Name,
			Published: published,
			FetchedAt: time.Now(),
		}

		payload, err := json.Marshal(news)
		if err != nil {
			log.Printf("marshal error: %v", err)
			continue
		}

		if err := writer.WriteMessages(ctx, kafka.Message{
			Key:   []byte(id),
			Value: payload,
		}); err != nil {
			log.Printf("write error: %v", err)
			continue
		}
		newCount++
	}

	if newCount > 0 {
		log.Printf("[%s] published %d new articles", src.Name, newCount)
	}
	return nil
}

func hashID(link string) string {
	h := sha256.Sum256([]byte(link))
	return fmt.Sprintf("%x", h)[:16]
}

func getBrokers() []string {
	if v := os.Getenv("KAFKA_BROKERS"); v != "" {
		return []string{v}
	}
	return []string{"localhost:9092"}
}
