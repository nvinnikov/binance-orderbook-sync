# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
# Install dependencies
pip install -r requirements.txt

# Run with default symbol (btcusdt)
python main.py

# Run with a specific symbol (CLI arg takes priority over env var)
python main.py ethusdt
SYMBOL=ethusdt python main.py
```

> **Note**: GitHub Actions cannot reach Binance API due to geo-restrictions (HTTP 451). Run locally or on a server in an allowed region.

## Architecture

Single-file application (`main.py`) implementing the [Binance Futures order book sync algorithm](https://binance-docs.github.io/apidocs/futures/en/#diff-book-depth-streams):

1. **Pre-buffer phase**: Connect to WebSocket (`wss://fstream.binance.com`) and collect `prebuffer_count` (default 50) depth events before fetching the snapshot, ensuring no gap between snapshot and live stream.

2. **Snapshot phase**: Fetch REST snapshot from `https://fapi.binance.com/fapi/v1/depth` with `lastUpdateId`.

3. **Buffer alignment**: Find the first buffered event where `event.U <= snapshot_last_id + 1 <= event.u`. If snapshot is ahead of buffer, extend buffer from WS until coverage is found (`extend_buffer_until_expected`).

4. **Apply buffer**: First buffered event is applied without `pu` check; subsequent events enforce `event.pu == lastUpdateId` to detect missed events.

5. **Live streaming loop**: Apply incoming WS events with strict `pu` continuity check. If continuity breaks, the whole process must restart.

**Order book storage**: Plain Python dicts `{"bids": {price: qty}, "asks": {price: qty}}` keyed by `float`. The `print_order_book` function sorts for display only — intentionally not part of the hot path. A production system would use a sorted structure (tree/heap).

**Pydantic models**: `SnapshotResponse` validates REST response; `DepthUpdateData` validates each WS depth event. Validation errors are caught and logged without crashing.

**Symbol configuration**: `SYMBOL` env var → default `btcusdt`. CLI arg (`sys.argv[1]`) overrides env var.

## Conclusions: keep them current

A conclusion is any number, verdict or comparison stated in README or docs ("+6.3% per trade", "fees exceed IL", "nothing survives costs", "matches the Orca SDK").

- Every conclusion has a row in [CLAIMS.md](CLAIMS.md): what is claimed, where it is stated, what it rests on (data, period, method), status.
- Statuses: `current`; `under review` (new evidence or a known flaw weakens it, not settled); `superseded` (replaced by a newer result, link it); `retracted` (wrong, nothing replaces it).
- When new data, a bug fix or a better method contradicts or weakens a conclusion, in the same change:
  1. update its row in CLAIMS.md, with the date, the reason and the new number;
  2. put a banner at the top of every doc that states it (format below), and fix the README summary and the project card;
  3. do not delete or quietly rewrite the old text: the banner explains and links the new result.
- Before changing a data source, a metric, a cost model or core math, read CLAIMS.md and re-check the conclusions that rest on it.
- A finding from another repo, session or agent that touches a conclusion here counts as new evidence: record it here, do not leave it in chat.
- When the project's purpose, status or decision changes, update the project card at the top of README in the same change.

Banner format:

> **Under review (YYYY-MM-DD).** <What is wrong or weaker, in one or two sentences, with the new number.> See [CLAIMS.md](CLAIMS.md) <id>.

(`Superseded` / `Retracted` instead of `Under review` as the status says.)
