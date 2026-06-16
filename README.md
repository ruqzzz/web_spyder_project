# Scalable Multithreaded Python Web Scraper

A robust, thread-safe, and server-compliant web scraping engine built in Python that crawls websites, respects site policies, and transforms unstructured HTML documents into structured, high-fidelity JSON/CSV datasets.

## Key Features

- **High-Performance Multithreading**: Utilizes Python's `concurrent.futures.ThreadPoolExecutor` to handle multiple operations concurrently, drastically shortening extraction windows.
- **Deduplication via SHA-256 Data Hashing**: Optimizes memory and avoids redundant server traffic by taking secure hashes of both the target URLs and the page content signature. This ensures zero double-processing or infinite redirect loops while keeping memory consumption to a strict minimum.
- **Bulletproof Server Compliance**:
  - Dynamically fetches and parses site-specific `robots.txt` directives using `urllib.robotparser`.
  - Configures user-configurable polite timeouts and delay thresholds between requests to prevent accidental server strain.
  - Automatically avoids binary files, skips non-HTML headers, and uses rotating core agent descriptors.
- **Hierarchical Structural Parsing**: Extracts high-value web elements into structured schemas:
  - Meta Headers (SEO keywords, alternate Titles, Graph tags)
  - Layout heading structures (`H1` through `H3`)
  - Organized tabular data from web tables converted to structural dictionaries
  - Compact text sample blocks
  - Unified relative URL transitions mapped back to absolute reference lists
- **Robust Output Management**: Exports results elegantly to configurable file locations in standard nested `.json` formats or tabular `.csv` files.

---

## Technical Architecture

Below is a breakdown of how the scraper addresses resource performance, deduplication, and courtesy:

```
[Target URLs List] 
       │
       ▼
 [Hash Check & Deduplication] ────(Known Hash)───► [Skip url request]
       │
       ▼ (New Unique Hash)
 [Robots.txt Parser Check] ──────(Disallowed)─────► [Skip url request]
       │
       ▼ (Crawl Allowed)
 [Polite Delay Pause]
       │
       ▼
 [Requests Multithread Worker Pool] ──► [Retrieve Unstructured Response]
                                                   │
                                                   ▼
                                         [SHA-256 Content Hash Verified?]
                                              │                       │
                                            (Yes)                    (No)
                                              ▼                       ▼
                                       [Skip parsing]       [BeautifulSoup Extractor]
                                                                      │
                                                                      ▼
                                                            [Structured Result JSON/CSV]
```

---

## Requirements

Recommended runtime environment: **Python 3.8+**

Dependencies list is specified in `requirements.txt`:
```bash
pip install -r requirements.txt
```

---

## Getting Started

Run the scraper using CLI command args:

### Default Run (Scrapes Books to Scrape demo site)
```bash
python scraper.py
```

### Advanced Scraping
Specify target directories, customized recursion parameters, threads, and rate throttle delays:
```bash
python scraper.py https://example.com https://another-site.org --workers 8 --depth 3 --delay 1.5 --format csv --output output/data.csv
```

### CLI Options Parameters
```
positional arguments:
  urls                  One or more absolute start URLs.

options:
  -h, --help            Show instructions.
  --workers WORKERS     Maximum active thread count (default: 5).
  --depth DEPTH         Maximum crawling recursion layer (default: 2).
  --delay DELAY         Polite pause delay between requests in seconds (default: 1.0).
  --format {json,csv}   File serialization type (default: "json").
  --output OUTPUT       Target export location path (default: "output/scraped_data.json").
  --no-robots           Skip check on site-specific robots.txt policy.
```

---

## Core Performance Features Explained

### 1. Unified URL & Content Signature Hashing
Storing full URLs as strings across millions of iterations induces heavy memory footprints. Instead, we condense values immediately to a lightweight 64-character hash index:
```python
hashlib.sha256(text.encode("utf-8")).hexdigest()
```
By storing and validating these hashes in a thread-safe local index structure, the scraper skips duplicate network visits and filters mirrored contents immediately before starting heavy HTML DOM parsing.

### 2. Lock-Safe Thread Pools
Using a thread-safe `Lock` prevents multiple scraper workers from writing to shared tracking dictionaries or appending to the structured storage cache simultaneously, ensuring no data loss or corruption during asynchronous operations:
```python
with self.state_lock:
    # Safely modify visited set and parsed data list
```

### 3. Graceful Network Resilience
Using a reusable `requests.Session()` improves speed by preserving TCP connections via connection pooling rather than constructing new handshake connections for every single URL.

---

## Git Version Control & Project Hygiene

Maintain pristine standards for clean repo deployment:

### Setup and Initial Deployment:
Initialize local git and branch:
```bash
# Initialize repository
git init -b main

# Stage source code assets and configs
git add scraper.py requirements.txt README.md .gitignore

# Commit changes securely
git commit -m "feat: implement high-performance multithreaded web scraper with content hashing and server compliance rules"
```

### Best Practices for Reproducibility:
1. Always activate a local Python virtual environment (`python -m venv venv`) first.
2. Keep your `requirements.txt` updated after adding packages using dependency locking.
3. Commit outputs or scraping runs selectively by maintaining local folder bans inside `.gitignore`.
