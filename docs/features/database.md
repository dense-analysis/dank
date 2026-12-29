# Stored data and database queries

DANK stores collected and processed records in ClickHouse. Downloaded media
files remain in the [asset directory](media.md). Native runs connect to your
configured ClickHouse instance; Docker provides a database and creates its
tables automatically. See [setup](../setup.md) for both modes.

## Where data lives

| Store | Holds |
| --- | --- |
| ClickHouse | Collected and processed content, and scrape history |
| Postgres | App state people edit, which has to be exactly right: so far, [sources](sources.md), used once `sources_in_database` is on |
| `storage.data_dir` | Downloaded media, browser profiles, reader refresh jobs and logs |
| `config.toml` | Settings and the default `sources` list, used while `sources_in_database` is off |

Postgres runs beside ClickHouse so app state can move there, starting with
[sources](sources.md). Collected content stays in ClickHouse, and no
transaction spans the two. See [setup](../setup.md#back-up-and-upgrade-postgres) to back up
Postgres, and [Postgres migrations](../development.md#postgres-migrations) to
change its schema.

## Tables

| Table | Contents |
| --- | --- |
| `scrape_runs` | Run timings, outcomes, totals and runtime limits |
| `scrape_source_runs` | Per-source timings, outcomes and counters |
| `scrape_x_login_reminders` | Append-only log of successful [X phone verification reminders](x.md#expired-sessions) |
| `site_feeds` | Discovered feed URLs and discovery timestamps |
| `raw_posts` | Source IDs, URLs, timestamps and retained payloads |
| `raw_assets` | Discovered asset references and download paths |
| `posts` | Processed content, author, timestamps and text embeddings |
| `assets` | Processed local-file references, types and sizes |
| `asset_retention` | First known media capture times and intentional retirement markers |
| `web_embedding_cache` | Cached search-query embeddings |

Raw tables retain repeated captures. Processed tables use replacement engines
to keep the latest version per identity: `(domain, post_id)` for posts and
`(domain, post_id, url)` for assets. Use `FINAL` when querying processed tables
to resolve replacement versions at read time.

[Scrubbing](retention.md) can remove older raw captures and media files while
retaining processed posts and all other saved tables.

See [scrape history](history.md) for run comparisons. History tables also require
`FINAL` to resolve their running and final versions.

## Archive data for testing

Run `make archive` for Docker or `make archive MODE=native` (equivalently
`uv run archive`) on the host. Rebuild an older Docker image with
`make up` first. The command uses the ClickHouse connection, data directory
and log path in `config.toml`. Python streams each table into the ZIP as
`clickhouse/<table>.native` using [ClickHouse Native](https://clickhouse.com/docs/reference/formats/Native)
binary blocks. Table files and logs use fast DEFLATE compression. Media files
are stored without recompression.
The completed file appears at `backups/dank-<UTC>.zip`.

Progress goes to standard error. Each bar tracks one stage. Native counts
completed tables and shows MiB written, assets count bytes copied, and logs
count files copied. A terminal updates in place. Docker and redirected
output use separate lines at stage boundaries and at most every 15 seconds
during a stage.

Pause processing and training first. The command locks out collection and
scrubbing, but reads each table separately. It includes the configured
ClickHouse database, downloaded files under `data/assets/`, current and
rotated application logs, and scrape and process run logs. Browser profiles,
JSON sidecars, partial downloads, configuration and Postgres are excluded.

**Archives are not safe to share in most cases.** Tables and logs are copied
without redaction. They may contain credentials, session IDs, signed URLs,
search queries and other private information.

Extract into an empty directory and load into a ClickHouse instance where
the source database name is unused. Run the client from the extracted
directory. The `dank.sql` script creates the schema, reads the binary files
using [FROM INFILE](https://clickhouse.com/docs/reference/statements/insert-into#inserting-data-from-a-file)
and creates materialized views last. Keep the `clickhouse/` directory beside
the script.

```sh
python3 -m zipfile -e /path/to/dank-20261216T165556960839Z.zip .
clickhouse client --multiquery < dank.sql
```

The SQL preserves absolute asset paths. For reader testing, make the extracted
assets available at the same path and set `storage.data_dir` accordingly.

## Query from the command line

The query tool uses the ClickHouse connection in `config.toml`:

**Native**

```sh
uv run clickhouse-query -q 'SELECT domain, count() FROM posts FINAL GROUP BY domain'
uv run clickhouse-query -q 'SELECT url, title FROM posts FINAL ORDER BY created_at DESC LIMIT 10'
uv run clickhouse-query -q 'SHOW CREATE TABLE posts'
```

**Docker**

```sh
docker compose run --rm dank clickhouse-query -q 'SELECT domain, count() FROM posts FINAL GROUP BY domain'
docker compose run --rm dank clickhouse-query -q 'SELECT url, title FROM posts FINAL ORDER BY created_at DESC LIMIT 10'
docker compose run --rm dank clickhouse-query -q 'SHOW CREATE TABLE posts'
```

It accepts a single `SELECT`, `SHOW` or `EXPLAIN` statement and rejects write
operations. Long values are abbreviated in the displayed output; use `--full`
to display them without truncation:

**Native**

```sh
uv run clickhouse-query --full -q 'SELECT payload FROM raw_posts LIMIT 1'
uv run clickhouse-query -q 'SELECT count() FROM posts FINAL'
```

**Docker**

```sh
docker compose run --rm dank clickhouse-query --full -q 'SELECT payload FROM raw_posts LIMIT 1'
docker compose run --rm dank clickhouse-query -q 'SELECT count() FROM posts FINAL'
```

Use `LIMIT` in the query to control how many rows are returned. `--full` changes
value formatting, not the number of rows fetched.

## Inspect a retained feed entry

RSS/Atom raw payloads contain `feed_xml` and `page_html`. Entries retained after
an article-fetch failure also carry `page_fetch_status: "failed"`:

**Native**

```sh
uv run clickhouse-query -q "SELECT url, scraped_at FROM raw_posts WHERE source = 'rss' AND JSONExtractString(payload, 'page_fetch_status') = 'failed' ORDER BY scraped_at DESC LIMIT 20"
```

**Docker**

```sh
docker compose run --rm dank clickhouse-query -q "SELECT url, scraped_at FROM raw_posts WHERE source = 'rss' AND JSONExtractString(payload, 'page_fetch_status') = 'failed' ORDER BY scraped_at DESC LIMIT 20"
```

This query shows retained failed captures, including earlier attempts that may
have been followed by a successful capture. It is not a list of pending retries.
See [RSS feeds](rss.md) for the retention setting and
[processing](processing.md) for how raw records become searchable posts.
