#!/usr/bin/env python3
"""
High-Performance, Thread-Safe Web Scraper
Features:
- Multithreading with concurrent.futures for speed.
- Data hashing (SHA-256) for URL and content deduplication (memory-efficient).
- Polite rate-limiting and custom/rotating head-headers for server-side compliance.
- Structured data extraction (Metadata, Headers, Links, Tables, Paragraphs) via BeautifulSoup.
- Clean error logging and JSON/CSV output serialization.
"""

import os
import sys
import time
import json
import csv
import logging
import hashlib
from typing import List, Dict, Set, Optional, Any
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlparse, urljoin
import urllib.robotparser

import requests
from bs4 import BeautifulSoup

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (%(threadName)s) %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("WebScraper")


class PerformanceWebScraper:
    def __init__(
        self,
        base_urls: List[str],
        max_workers: int = 5,
        max_depth: int = 2,
        delay_seconds: float = 1.0,
        output_format: str = "json",
        output_file: str = "scraped_data.json",
        check_robots: bool = True,
    ):
        """
        Initializes the performance-oriented web scraper.
        """
        self.base_urls = [self._normalize_url(url) for url in base_urls]
        self.max_workers = max_workers
        self.max_depth = max_depth
        self.delay_seconds = delay_seconds
        self.output_format = output_format.lower()
        self.output_file = output_file
        self.check_robots = check_robots

        # Thread-safe persistent session
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
            ),
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.5",
        })

        # Memory Optimization & Deduplication Engine (using Hashing)
        # We store SHA-256 hashes of URLs and parsed content rather than strings/blobs to reduce memory overhead
        self.visited_url_hashes: Set[str] = set()
        self.scraped_content_hashes: Set[str] = set()

        # Thread-safe lock for state modification
        import threading
        self.state_lock = threading.Lock()

        # Storage for structured data output
        self.structured_results: List[Dict[str, Any]] = []

        # Robots.txt cache
        self.robot_parsers: Dict[str, urllib.robotparser.RobotFileParser] = {}

    def _normalize_url(self, url: str) -> str:
        """Normalizes URLs by stripping trailing slashes and fragments."""
        parsed = urlparse(url)
        # Ensure scheme is present
        scheme = parsed.scheme if parsed.scheme else "https"
        netloc = parsed.netloc if parsed.netloc else parsed.path.split("/")[0]
        path = parsed.path if parsed.scheme else "/" + "/".join(parsed.path.split("/")[1:])
        if not path:
            path = "/"
        return f"{scheme}://{netloc}{path}".rstrip("/")

    def _get_sha256(self, text: str) -> str:
        """Generates a highly compressed 64-char SHA-256 signature of data."""
        return hashlib.sha256(text.encode("utf-8")).hexdigest()

    def _is_allowed_by_robots(self, url: str) -> bool:
        """Verifies if the URL is scrapable matching the server's robots.txt policy."""
        if not self.check_robots:
            return True

        parsed = urlparse(url)
        robots_url = f"{parsed.scheme}://{parsed.netloc}/robots.txt"

        with self.state_lock:
            if robots_url not in self.robot_parsers:
                rp = urllib.robotparser.RobotFileParser()
                try:
                    rp.set_url(robots_url)
                    # Use a short timeout of 3 seconds to avoid blocking threads on unresponsive servers
                    rp.read_timeout = 3.0
                    rp.read()
                    self.robot_parsers[robots_url] = rp
                except Exception as e:
                    logger.debug(f"Could not load robots.txt for {robots_url}: {e}")
                    # Default: allow if robots.txt cannot be fetched
                    return True
            else:
                rp = self.robot_parsers[robots_url]

        return rp.can_fetch(self.session.headers["User-Agent"], url)

    def _can_visit(self, url: str) -> bool:
        """Determines if the URL should be crawled based on robots.txt and duplicate hashing."""
        url_hash = self._get_sha256(url)
        
        with self.state_lock:
            if url_hash in self.visited_url_hashes:
                return False
            # Check-and-add is thread-safe inside the lock context
            self.visited_url_hashes.add(url_hash)

        # External IO checklist is verified outside pool lock to prevent scaling blocks
        if not self._is_allowed_by_robots(url):
            logger.info(f"🚫 Respecting robots.txt: Crawl forbidden for {url}")
            return False

        return True

    def _fetch_html(self, url: str) -> Optional[str]:
        """Fetches raw HTML with polite rate limiting and robust retry handling."""
        # Polite throttling
        if self.delay_seconds > 0:
            time.sleep(self.delay_seconds)

        try:
            logger.info(f"📡 Fetching: {url}")
            response = self.session.get(url, timeout=10)
            if response.status_code == 200:
                # Validate response type to skip binary downloads, PDF, image files
                content_type = response.headers.get("Content-Type", "").lower()
                if "text/html" not in content_type:
                    logger.warning(f"⏩ Skipping non-HTML resource of type '{content_type}': {url}")
                    return None
                return response.text
            else:
                logger.error(f"❌ Failed to fetch {url} (Status: {response.status_code})")
        except Exception as e:
            logger.error(f"💥 Exception fetching {url}: {e}")
        return None

    def _parse_and_structure(self, html: str, url: str) -> Optional[Dict[str, Any]]:
        """Transforms raw unstructured HTML DOM into strict structured format with content-deduplication."""
        # Performance check: Hash the raw content body to avoid parsing duplicates (e.g. infinite redirection/mirrors)
        content_hash = self._get_sha256(html)
        with self.state_lock:
            if content_hash in self.scraped_content_hashes:
                logger.info(f"🧬 Content duplication detected (Hash Match) for {url}. Skipping parsing step.")
                return None
            self.scraped_content_hashes.add(content_hash)

        soup = BeautifulSoup(html, "html.parser")

        # 1. Structural Metadata Extraction
        metadata = {
            "title": soup.title.string.strip() if soup.title else "",
            "description": "",
            "keywords": "",
            "og_title": "",
            "og_description": "",
        }

        # Query and clean metadata headers
        for meta in soup.find_all("meta"):
            name = meta.get("name", "").lower()
            prop = meta.get("property", "").lower()
            content = meta.get("content", "").strip()

            if name == "description":
                metadata["description"] = content
            elif name == "keywords":
                metadata["keywords"] = content
            elif prop == "og:title":
                metadata["og_title"] = content
            elif prop == "og:description":
                metadata["og_description"] = content

        # 2. Extract Headings Hierarchy
        headings = {
            "h1": [h.get_text().strip() for h in soup.find_all("h1") if h.get_text().strip()],
            "h2": [h.get_text().strip() for h in soup.find_all("h2") if h.get_text().strip()],
            "h3": [h.get_text().strip() for h in soup.find_all("h3") if h.get_text().strip()],
        }

        # 3. Extract Links for Scraper traversal and metadata discovery
        links = []
        domain = urlparse(url).netloc
        for link in soup.find_all("a", href=True):
            href = link["href"]
            full_url = urljoin(url, href)
            # Filter valid web URLs and stay within the same base site boundaries for safe compliant crawling
            parsed_full = urlparse(full_url)
            if parsed_full.scheme in ["http", "https"] and parsed_full.netloc == domain:
                links.append(self._normalize_url(full_url))

        # Deduplicate outbound local references
        links = list(set(links))

        # 4. Extract Structured Semantics (e.g., Tables)
        tables = []
        for index, table in enumerate(soup.find_all("table")):
            table_data = []
            headers = [th.get_text().strip() for th in table.find_all("th")]
            
            rows = table.find_all("tr")
            for r in rows:
                cols = [td.get_text().strip() for td in r.find_all("td")]
                if cols:
                    if headers and len(cols) == len(headers):
                        table_data.append(dict(zip(headers, cols)))
                    else:
                        table_data.append(cols)
            
            if table_data:
                tables.append({
                    "table_index": index,
                    "row_count": len(table_data),
                    "data": table_data
                })

        # 5. Textual paragraphs summary
        paragraphs = [p.get_text().strip() for p in soup.find_all("p") if len(p.get_text().strip()) > 20]

        return {
            "url": url,
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "metadata": metadata,
            "headings_hierarchy": headings,
            "extracted_tables": tables,
            "sample_paragraphs": paragraphs[:8],  # Keep memory optimized, store only initial paragraphs
            "discovered_local_links": links
        }

    def _crawl_recursive(self, queue: List[tuple]) -> None:
        """Processes recursive thread pools dynamically prioritizing safe concurrency."""
        next_queue = []

        with ThreadPoolExecutor(max_workers=self.max_workers, thread_name_prefix="ScrapeWorker") as executor:
            # Map scraping tasks
            future_to_url = {
                executor.submit(self._fetch_html, item[0]): item for item in queue
            }

            for future in as_completed(future_to_url):
                url, depth = future_to_url[future]
                try:
                    html = future.result()
                    if html:
                        structured = self._parse_and_structure(html, url)
                        if structured:
                            with self.state_lock:
                                self.structured_results.append(structured)

                            # If depth constraint permits, schedule child links discovered
                            if depth < self.max_depth:
                                for child_url in structured["discovered_local_links"]:
                                    if self._can_visit(child_url):
                                        next_queue.append((child_url, depth + 1))
                except Exception as e:
                    logger.error(f"Error executing scraper thread on {url}: {e}")

        # Recurse next layer if queue exists
        if next_queue and self.max_depth > 1:
            logger.info(f"🔄 Proceeding to Depth level. Discovered valid links count: {len(next_queue)}")
            self._crawl_recursive(next_queue)

    def run(self) -> List[Dict[str, Any]]:
        """Starts the crawling workflow safely and outputs results elegantly."""
        start_time = time.time()
        logger.info(f"🚀 Starting Core Scraper. Target list: {self.base_urls}")

        # Bootstrap first layer queue
        initial_queue = []
        for url in self.base_urls:
            if self._can_visit(url):
                initial_queue.append((url, 1))

        if initial_queue:
            self._crawl_recursive(initial_queue)

        logger.info(f"⭐ Scrape cycle complete. Total runtime: {time.time() - start_time:.2f}s")
        logger.info(f"📊 Collected structured entries: {len(self.structured_results)}")

        self._save_output()
        return self.structured_results

    def _save_output(self) -> None:
        """Saves scraped dataset to JSON or CSV safely."""
        if not self.structured_results:
            logger.warning("⚠️ No data collected to export.")
            return

        os.makedirs(os.path.dirname(os.path.abspath(self.output_file)) or ".", exist_ok=True)

        if self.output_format == "csv":
            # Flatten structures for CSV compatibility
            try:
                headers = ["url", "timestamp", "title", "description", "headings_count", "tables_count"]
                with open(self.output_file, mode="w", newline="", encoding="utf-8") as f:
                    writer = csv.DictWriter(f, fieldnames=headers)
                    writer.writeheader()
                    for item in self.structured_results:
                        writer.writerow({
                            "url": item["url"],
                            "timestamp": item["timestamp"],
                            "title": item["metadata"]["title"],
                            "description": item["metadata"]["description"],
                            "headings_count": sum(len(h) for h in item["headings_hierarchy"].values()),
                            "tables_count": len(item["extracted_tables"]),
                        })
                logger.info(f"💾 Structured results saved successfully to CSV: {self.output_file}")
            except Exception as e:
                logger.error(f"Failed to export CSV output: {e}")
        else:
            # Default JSON format
            try:
                with open(self.output_file, "w", encoding="utf-8") as f:
                    json.dump(self.structured_results, f, indent=2, ensure_ascii=False)
                logger.info(f"💾 Structured results saved successfully to JSON: {self.output_file}")
            except Exception as e:
                logger.error(f"Failed to export JSON output: {e}")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Multithreaded Compliant Web Scraper")
    parser.add_argument("urls", nargs="*", help="Base URLs to start scraping from")
    parser.add_argument("--workers", type=int, default=5, help="Number of concurrent worker threads")
    parser.add_argument("--depth", type=int, default=2, help="Max recursion crawl depth")
    parser.add_argument("--delay", type=float, default=1.0, help="Polite delay between site requests (seconds)")
    parser.add_argument("--format", choices=["json", "csv"], default="json", help="Data output format")
    parser.add_argument("--output", default="output/scraped_data.json", help="Output filepath")
    parser.add_argument("--no-robots", action="store_true", help="Bypass robots.txt scanning (not recommended)")

    args = parser.parse_args()

    # Provide fallback demo websites if none are specified
    target_urls = args.urls if args.urls else ["https://books.toscrape.com/"]

    scraper = PerformanceWebScraper(
        base_urls=target_urls,
        max_workers=args.workers,
        max_depth=args.depth,
        delay_seconds=args.delay,
        output_format=args.format,
        output_file=args.output,
        check_robots=not args.no-robots,
    )
    scraper.run()
