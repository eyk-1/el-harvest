# el-harvest

Reusable pieces for polite, resumable data harvesting: a small HTTP JSON client with rate limiting and retries, plus an incremental SQLite record store. The code is source-neutral and does not contain ScreenShelf's schema, catalog mappings, SQL exports, or harvested data.

This reusable harvester was made for collecting movie, television, and anime metadata for [ScreenShelf](https://github.com/Fahad2129/screenshelf). The public repository contains generalized harvesting components; ScreenShelf-specific adapters and publishing tools remain private.

## Inspiration

The incremental persistence and resume approach was inspired by CodeJynx's article, [How I extracted 200,000+ movies from the internet and gave it away for free](https://codejynx.medium.com/how-i-extracted-200-000-movies-from-the-internet-and-gave-it-away-for-free-d27d44c7b590). This repository is an independent implementation. The article describes a different project and data source; its code is not included here.

## Install

Requires Python 3.10 or newer.

```console
python -m pip install -e .
```

## Quick start

```python
from el_harvest import HttpJsonClient, SQLiteStore

client = HttpJsonClient(
    user_agent="ExampleHarvester/1.0 (contact: you@example.com)",
    min_interval=1.0,
)

# The client provides request mechanics; your source adapter supplies the URL
# and translates the response into records with stable source IDs.
response = client.get_json("https://api.example.org/items")

with SQLiteStore("data/staging.sqlite3") as store:
    for item in response["items"]:
        result = store.upsert_record("example", str(item["id"]), item)
        print(result)  # inserted, updated, or unchanged

    # Mark a source window complete only after all its records were saved.
    store.mark_window("example", "page:1", "complete")
```

`upsert_record` uses `(source, source_id)` as its key. Re-running a completed or
interrupted harvest updates changed payloads and leaves unchanged records alone.
The store keeps JSON payloads and does not prescribe a title/person/episode schema.

## Components

- `HttpJsonClient`: GET/POST JSON requests, a configurable minimum interval,
  timeouts, retry/backoff for transient network errors and server responses, and
  support for `Retry-After` on rate limits.
- `SQLiteStore`: source-keyed JSON records with content hashes and timestamps,
  plus resumable per-source window status.

These are building blocks, not a turnkey scraper. Add an adapter for a source's
permitted API or downloadable dataset, use stable source IDs, and follow that
source's terms, attribution requirements, and rate limits. Do not use this
library to bypass access controls or site restrictions.

## Local files and data

SQLite databases are runtime outputs and should stay local. This repository does
not include harvested data, generated exports, credentials, or ScreenShelf's
private database/import scripts.
