CREATE TABLE IF NOT EXISTS sentiment_results (
    id               TEXT PRIMARY KEY,
    title            TEXT NOT NULL,
    link             TEXT,
    source           TEXT,
    tickers          TEXT[] NOT NULL DEFAULT '{}',
    sentiment_label  TEXT NOT NULL,
    sentiment_score  DOUBLE PRECISION NOT NULL,
    processed_at     TIMESTAMPTZ NOT NULL,
    inserted_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_sentiment_results_tickers ON sentiment_results USING GIN (tickers);
CREATE INDEX IF NOT EXISTS idx_sentiment_results_processed_at ON sentiment_results (processed_at DESC);
