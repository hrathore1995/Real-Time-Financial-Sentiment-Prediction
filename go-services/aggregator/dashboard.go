package main

const dashboardHTML = `<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8">
<title>Live Financial Sentiment</title>
<style>
  body { font-family: -apple-system, BlinkMacSystemFont, sans-serif; background: #0f1117; color: #e6e6e6; margin: 0; padding: 2rem; }
  h1 { font-weight: 600; margin-bottom: 0.25rem; }
  .sub { color: #8a8f98; margin-bottom: 2rem; }
  .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(260px, 1fr)); gap: 1rem; }
  .card { background: #171923; border-radius: 12px; padding: 1.25rem; border: 1px solid #262a36; }
  .ticker { font-size: 1.4rem; font-weight: 700; }
  .score { font-size: 2rem; font-weight: 700; margin: 0.5rem 0; }
  .pos { color: #4ade80; }
  .neg { color: #f87171; }
  .neutral { color: #a1a1aa; }
  .meta { color: #8a8f98; font-size: 0.85rem; }
  .headline { font-size: 0.85rem; color: #c7c9d1; margin-top: 0.5rem; border-top: 1px solid #262a36; padding-top: 0.5rem; min-height: 2.4em; }
  .empty { color: #8a8f98; }
</style>
</head>
<body>
<h1>Live Financial Sentiment</h1>
<div class="sub">RSS &rarr; Go ingestor &rarr; Redpanda &rarr; Go router &rarr; Python NLP &rarr; Redpanda &rarr; Go aggregator. Refreshes every 5s.</div>
<div class="grid" id="grid"><div class="empty">Waiting for the first articles to flow through the pipeline...</div></div>
<script>
async function load() {
  try {
    const res = await fetch('/api/tickers');
    const data = await res.json();
    const grid = document.getElementById('grid');
    if (!data || data.length === 0) {
      grid.innerHTML = '<div class="empty">Waiting for the first articles to flow through the pipeline...</div>';
      return;
    }
    grid.innerHTML = '';
    data.forEach(function (t) {
      var cls = t.avg_score > 0.15 ? 'pos' : (t.avg_score < -0.15 ? 'neg' : 'neutral');
      var headline = (t.recent && t.recent[0]) ? t.recent[0].title : '';
      var card = document.createElement('div');
      card.className = 'card';

      var tickerEl = document.createElement('div');
      tickerEl.className = 'ticker';
      tickerEl.textContent = t.ticker;

      var scoreEl = document.createElement('div');
      scoreEl.className = 'score ' + cls;
      scoreEl.textContent = t.avg_score.toFixed(2);

      var metaEl = document.createElement('div');
      metaEl.className = 'meta';
      metaEl.textContent = t.count + ' articles tracked';

      var headlineEl = document.createElement('div');
      headlineEl.className = 'headline';
      headlineEl.textContent = headline;

      card.appendChild(tickerEl);
      card.appendChild(scoreEl);
      card.appendChild(metaEl);
      card.appendChild(headlineEl);
      grid.appendChild(card);
    });
  } catch (e) {
    console.error('failed to load sentiment data', e);
  }
}
load();
setInterval(load, 5000);
</script>
</body>
</html>`
