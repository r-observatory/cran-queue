# CRAN Queue Monitor

Snapshots of the [CRAN incoming queue](https://cran.r-project.org/incoming/), taken every hour. Each snapshot records every package then sitting in one of the incoming folders (inspect, newbies, pending, pretest, publish, recheck, waiting, a reviewer's initials, and so on), so it shows how long packages wait before they appear on CRAN.

The snapshots since 2026-03-09 are this pipeline's own. Those from 2020-09-12 up to then come from the [cransays](https://github.com/r-hub/cransays) project of R-hub, which scraped the same pages.

The data is stored in a SQLite database (`queue.db`) and published in GitHub releases, split by year and compressed with zstd:

- Every hourly release carries `queue-current.db.zst`, this year's `queue_snapshots` rows plus every other table whole, beside a `manifest.json` that gives the size and sha256 of each file and lists the history parts.
- Each closed year of `queue_snapshots` is in its own release, `history-YYYY`, as `queue-YYYY.db.zst`. A year's part is written once, by the first run after the year ends, and never changes. Rows keep their ids from the full database. One reading of 2026 was found after that year was closed: `queue-reading-2026-09-17-2106.csv` on the `history-2026` release has its 267 rows, which no database has.

So one year of snapshots never needs more than one download, and nothing re-uploads history that cannot change. Releases from before the split (until 2026-10-31) carry the whole history as one `queue.db.zst`, and older ones a plain `queue.db`. For every table of every pipeline in one file, use `observatory.db` from [r-observatory/data](https://github.com/r-observatory/data).

## Data Access

Each example downloads the latest release, then the history parts its manifest lists, and puts them together in `queue.db`. Skip the parts loop if you only need the current year.

### CLI

```bash
gh release download --repo r-observatory/cran-queue --pattern "queue-current.db.zst" --pattern "manifest.json"
zstd -d queue-current.db.zst -o queue.db
jq -r '.parts[] | "\(.tag) \(.asset)"' manifest.json | while read -r tag asset; do
  gh release download "$tag" --repo r-observatory/cran-queue --pattern "$asset"
  zstd -d -f "$asset" -o part.db
  sqlite3 queue.db "ATTACH 'part.db' AS p; INSERT INTO queue_snapshots SELECT * FROM p.queue_snapshots; DETACH p;"
done
```

### R

```r
base <- "https://github.com/r-observatory/cran-queue/releases"
download.file(file.path(base, "latest/download/queue-current.db.zst"), "queue-current.db.zst", mode = "wb")
download.file(file.path(base, "latest/download/manifest.json"), "manifest.json", mode = "wb")
system2("zstd", c("-d", "-f", "queue-current.db.zst", "-o", "queue.db"))  # needs the zstd command

library(RSQLite)
con <- dbConnect(SQLite(), "queue.db")
for (p in jsonlite::fromJSON("manifest.json", simplifyVector = FALSE)$parts) {
  download.file(file.path(base, "download", p$tag, p$asset), p$asset, mode = "wb")
  system2("zstd", c("-d", "-f", p$asset, "-o", "part.db"))
  dbExecute(con, "ATTACH 'part.db' AS p")
  dbExecute(con, "INSERT INTO queue_snapshots SELECT * FROM p.queue_snapshots")
  dbExecute(con, "DETACH p")
}
snapshots <- dbReadTable(con, "queue_snapshots")
stats <- dbReadTable(con, "queue_stats")
dbDisconnect(con)
```

### Python

```python
import json
import shutil
import sqlite3
import urllib.request
from compression import zstd  # Python 3.14+; on older versions use the zstandard package

base = "https://github.com/r-observatory/cran-queue/releases"

def fetch(url, compressed, out):
    urllib.request.urlretrieve(url, compressed)
    with zstd.open(compressed) as src, open(out, "wb") as dst:
        shutil.copyfileobj(src, dst)

fetch(f"{base}/latest/download/queue-current.db.zst", "queue-current.db.zst", "queue.db")
urllib.request.urlretrieve(f"{base}/latest/download/manifest.json", "manifest.json")

con = sqlite3.connect("queue.db")
for part in json.load(open("manifest.json"))["parts"]:
    fetch(f"{base}/download/{part['tag']}/{part['asset']}", part["asset"], "part.db")
    con.execute("ATTACH 'part.db' AS p")
    con.execute("INSERT INTO queue_snapshots SELECT * FROM p.queue_snapshots")
    con.commit()
    con.execute("DETACH p")
print(con.execute("SELECT COUNT(*), MIN(snapshot_time) FROM queue_snapshots").fetchone())
con.close()
```

## What to know before you use it

- `queue-current.db` holds only this year's `queue_snapshots`; every other table is whole, back to 2020. Count or time anything over several years only after adding the history parts.
- A folder with initials, such as `UL`, `KL` or `BA`, is a CRAN reviewer's. `queue_history_daily` and `queue_submissions` put these, and every other folder they do not know, under `human`. That includes `toomany`, which first appeared on 2026-12-09 and has held files since 2026-12-10; what it is for is not known here.
- `queue_stats.total_packages` counts rows in `queue_snapshots`, so a package that waits a day is counted about 24 times. It is not a number of packages.
- An empty queue leaves no row in `queue_snapshots`, but it does leave one in `queue_scrapes`. Use `queue_scrapes` to tell a quiet hour from an hour nobody looked.
- Hours are missing, and in some months most of them: November 2026 has 101 scrapes. Since 2026-12-11 the runs start on time. Several days around each New Year have no snapshots.
- The clocks change. The times of readings (`snapshot_time`, and `first_seen` and `last_seen` in `queue_submissions`) are UTC since 2026-03-09 21:02 and Vienna time before, one hour ahead of UTC in winter and two in summer. `submitted_at` is Vienna time in readings since 2022-05-03 15:00 and UTC in earlier ones; it is NULL from 2020-09-14 to 2022-02-14.
- Bring both to one clock before you subtract. As stored, a span from a reading before 2026-03-09 21:02 to one after it is one hour too short, or two if it began in summer. The time from `submitted_at` to a reading is one or two hours too short for readings since 2026-03-09 21:02, right for those between 2022-05-03 15:00 and then unless daylight saving began or ended in between, and one or two hours too long for earlier ones.

## Schema

| Table | One row per | Key |
|---|---|---|
| `queue_snapshots` | package in a folder at one scrape | `id` |
| `queue_scrapes` | scrape, with the packages it found | `snapshot_time` |
| `queue_folder_reads` | folder read by a scrape | `snapshot_time`, `folder` |
| `queue_submissions` | version submitted, with when it was first and last seen, and its last folder | `package`, `version` |
| `queue_history_daily` | day and folder, with the packages in it at the last scrape of the day | `date`, `folder` |
| `queue_stats` | month and folder | `month`, `folder` |
| `queue_archive_episodes` | file seen in `incoming/archive/` | `package`, `version`, `mtime` |
| `queue_archive_reads` | read of `incoming/archive/` | `read_at` |
| `data_dictionary` | table or column, with what it means | `table_name`, `column_name` |

### `queue_snapshots`

| Column | Type | Description |
|---|---|---|
| `id` | INTEGER | Primary key (autoincrement) |
| `snapshot_time` | TEXT | Time of the reading: UTC since 2026-03-09 21:02, Vienna time before |
| `package` | TEXT | Package name |
| `version` | TEXT | Package version |
| `folder` | TEXT | Incoming subfolder (e.g., inspect, pending, pretest), or a reviewer's initials |
| `submitted_at` | TEXT | Time the CRAN incoming page shows for the file, in some rows only the date: Vienna time in readings since 2022-05-03 15:00, UTC in earlier ones |

### `queue_stats`

| Column | Type | Description |
|---|---|---|
| `month` | TEXT | Year-month (e.g., 2026-03) |
| `folder` | TEXT | Incoming subfolder |
| `total_packages` | INTEGER | Snapshot rows that month in that folder, not distinct packages |

### `queue_archive_episodes`

CRAN's `incoming/archive/` folder, read by the first run of each UTC day. The hourly scrape skips this folder. One row per archived file; a version uploaded more than once has one row per upload.

The folder records presence only and says nothing about why a file is there: its version may still be in the queue, a newer upload may follow, or the version may be published later. No outcome is stored; that is left to be derived downstream.

| Column | Type | Description |
|---|---|---|
| `package` | TEXT | Package name |
| `version` | TEXT | Package version, `NA` when the file name does not split into package and version |
| `mtime` | TEXT | Last-modified time as the listing shows it, `YYYY-MM-DD HH:MM` on CRAN's server clock (Europe/Vienna), the same clock as `submitted_at`. It is the upload time, not the time the file was archived |
| `size_kb` | REAL | Size in kilobytes as the listing rounds it (`2.6M` is 2662.4) |
| `first_seen` | TEXT | UTC time of the first read that listed the file |
| `last_seen` | TEXT | UTC time of the latest read that listed it |

A file was not in the listing at the read before its `first_seen`, so it appeared between those two reads, whose times are in `queue_archive_reads`. For files listed by the earliest read, `first_seen` is only when reading began: they may have been archived earlier.

### `queue_archive_reads`

| Column | Type | Description |
|---|---|---|
| `read_at` | TEXT | UTC time of the read, the snapshot time of the run that made it |
| `listed` | INTEGER | Files the listing held |

A file whose `last_seen` is older than the latest `read_at` has left the folder. A day with no read row was not read, so files that came and went that day are missing.

### `queue_folder_reads`

One row per folder per scrape. Scrapes before this table was added have no rows. A scrape with an `error` or `not_index` row lost that folder, so its count in `queue_scrapes` and the day's `queue_history_daily` row may be short.

| Column | Type | Description |
|---|---|---|
| `snapshot_time` | TEXT | UTC timestamp of the scrape, as in `queue_scrapes` |
| `folder` | TEXT | Incoming subfolder the scrape listed |
| `outcome` | TEXT | `ok`, `error` (the fetch failed) or `not_index` (the page was not that folder's index) |
| `listed` | INTEGER | Tarball rows read from the page, NULL on `error` |

## Update Schedule

A run starts every hour and publishes a new release about two minutes later, tagged `vYYYYMMDD-HHMMSS`. The first run of each UTC day also reads `incoming/archive/` into `queue_archive_episodes`. Each run downloads the current year and all history parts and works on the full history.

To see how fresh the data is, read `generated_at` in [manifest.json](https://github.com/r-observatory/cran-queue/releases/latest/download/manifest.json); `coverage` there gives the first and last time in each table.

## License

The data is scraped from [CRAN](https://cran.r-project.org/incoming/), which is maintained by the R Foundation. This repository provides the scraping infrastructure and historical snapshots. Please respect CRAN's terms of use.

## Feedback

Found a bug, a wrong number, or a missing package? Report it at [r-observatory/feedback](https://github.com/r-observatory/feedback/issues/new/choose). All feedback about R Observatory, the site, the data, and the pipelines, is tracked in one place.
