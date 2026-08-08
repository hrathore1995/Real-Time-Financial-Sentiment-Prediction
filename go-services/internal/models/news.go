// Package models defines the message schemas shared across every stage of the
// pipeline (Go ingestor -> Go router -> Python sentiment service -> Go aggregator).
// Keeping these in one place means every service agrees on the wire format.
package models

import "time"

// RawNews is what the ingestor publishes to the "raw-news" topic straight
// from an RSS feed, before any filtering or enrichment has happened.
type RawNews struct {
	ID        string    `json:"id"`
	Title     string    `json:"title"`
	Link      string    `json:"link"`
	Source    string    `json:"source"`
	Published time.Time `json:"published"`
	FetchedAt time.Time `json:"fetched_at"`
}

// EnrichedNews is what the router publishes to "enriched-news" after matching
// an article against the ticker keyword list. Only articles that mention at
// least one tracked ticker make it this far.
type EnrichedNews struct {
	RawNews
	Tickers []string `json:"tickers"`
}

// SentimentResult is produced by the Python NLP service after scoring an
// EnrichedNews item, and published to "sentiment-results" for the Go
// aggregator to fold into its live rolling averages.
type SentimentResult struct {
	ID             string    `json:"id"`
	Title          string    `json:"title"`
	Link           string    `json:"link"`
	Source         string    `json:"source"`
	Tickers        []string  `json:"tickers"`
	SentimentLabel string    `json:"sentiment_label"`
	SentimentScore float64   `json:"sentiment_score"`
	ProcessedAt    time.Time `json:"processed_at"`
}
