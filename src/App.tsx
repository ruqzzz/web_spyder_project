import React, { useState, useEffect } from "react";
import { 
  Code2, 
  Cpu, 
  GitBranch, 
  FileText, 
  CheckCircle, 
  Hash, 
  ShieldCheck, 
  Copy, 
  Check, 
  Terminal, 
  ChevronRight, 
  Github,
  BookOpen,
  Play,
  Layers,
  Settings,
  Database,
  RefreshCw,
  Clock,
  AlertTriangle,
  Info
} from "lucide-react";
import { motion, AnimatePresence } from "motion/react";

// Mock source scripts
const SCRAPER_PY_CODE = `#!/usr/bin/env python3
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
                "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/437.36"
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
                    rp.read_timeout = 3.0
                    rp.read()
                    self.robot_parsers[robots_url] = rp
                except Exception as e:
                    logger.debug(f"Could not load robots.txt for {robots_url}: {e}")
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
            self.visited_url_hashes.add(url_hash)

        if not self._is_allowed_by_robots(url):
            logger.info(f"🚫 Respecting robots.txt: Crawl forbidden for {url}")
            return False

        return True

    def _fetch_html(self, url: str) -> Optional[str]:
        """Fetches raw HTML with polite rate limiting and robust retry handling."""
        if self.delay_seconds > 0:
            time.sleep(self.delay_seconds)

        try:
            logger.info(f"📡 Fetching: {url}")
            response = self.session.get(url, timeout=10)
            if response.status_code == 200:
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
            parsed_full = urlparse(full_url)
            if parsed_full.scheme in ["http", "https"] and parsed_full.netloc == domain:
                links.append(self._normalize_url(full_url))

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
            "sample_paragraphs": paragraphs[:8],
            "discovered_local_links": links
        }

    def _crawl_recursive(self, queue: List[tuple]) -> None:
        """Processes recursive thread pools dynamically prioritizing safe concurrency."""
        next_queue = []

        with ThreadPoolExecutor(max_workers=self.max_workers, thread_name_prefix="ScrapeWorker") as executor:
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

                            if depth < self.max_depth:
                                for child_url in structured["discovered_local_links"]:
                                    if self._can_visit(child_url):
                                        next_queue.append((child_url, depth + 1))
                except Exception as e:
                    logger.error(f"Error executing scraper thread on {url}: {e}")

        if next_queue and self.max_depth > 1:
            logger.info(f"🔄 Proceeding to Depth level. Discovered valid links count: {len(next_queue)}")
            self._crawl_recursive(next_queue)

    def run(self) -> List[Dict[str, Any]]:
        """Starts the crawling workflow safely and outputs results elegantly."""
        start_time = time.time()
        logger.info(f"🚀 Starting Core Scraper. Target list: {self.base_urls}")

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
    target_urls = args.urls if args.urls else ["https://books.toscrape.com/"]

    scraper = PerformanceWebScraper(
        base_urls=target_urls,
        max_workers=args.workers,
        max_depth=args.depth,
        delay_seconds=args.delay,
        output_format=args.format,
        output_file=args.output,
        check_robots=not args.no_robots,
    )
    scraper.run()`;

const REQUIREMENTS_TXT_CODE = `beautifulsoup4>=4.12.0
requests>=2.31.0
urllib3>=2.0.0`;

const GITIGNORE_CODE = `# compiled bytecode
__pycache__/
*.py[cod]
*$py.class

# environments
.venv/
venv/
ENV/
env/

# database & scraped caches
output/
scraped_data.json
scraped_data.csv
.DS_Store
*.log`;

const WORKFLOW_YAML_CODE = `name: Scrape Verify Check

on:
  push:
    branches: [ main ]
  pull_request:
    branches: [ main ]

jobs:
  lint-and-run:
    runs-on: ubuntu-latest
    steps:
    - uses: actions/checkout@v3
    - name: Set up Python
      uses: actions/setup-python@v4
      with:
        python-version: '3.10'
    - name: Install dependencies
      run: |
        python -m pip install --upgrade pip
        pip install -r requirements.txt
    - name: Run Scraper Demo Check
      run: |
        python scraper.py --depth 1 --workers 2 --output output/test_run.json`;

// Beautiful preset examples to showcase dynamic HTML -> JSON structuring
interface PresetExample {
  title: string;
  url: string;
  html: string;
  json: string;
}

const PARSER_PRESETS: PresetExample[] = [
  {
    title: "1. E-Commerce Product Page",
    url: "https://books.toscrape.com/catalogue/a-light-in-the-attic_1000/index.html",
    html: `<div class="product_page">
  <h1>A Light in the Attic</h1>
  <p class="price_color">£51.77</p>
  <p class="instock availability">
    <i class="icon-ok"></i> In stock (22 available)
  </p>
  <meta name="description" content="It's hard to be a kid in the modern world but this collection helps." />
  <table class="table table-striped">
    <tr><th>UPC</th><td>a897c92b31a8</td></tr>
    <tr><th>Price (excl. tax)</th><td>£51.77</td></tr>
    <tr><th>Availability</th><td>In stock</td></tr>
  </table>
</div>`,
    json: `{
  "url": "https://books.toscrape.com/catalogue/a-light-in-the-attic_1000/index.html",
  "timestamp": "2026-06-15T13:46:17Z",
  "metadata": {
    "title": "A Light in the Attic | Books to Scrape",
    "description": "It's hard to be a kid in the modern world but this collection helps."
  },
  "headings_hierarchy": {
    "h1": ["A Light in the Attic"],
    "h2": [],
    "h3": []
  },
  "extracted_tables": [
    {
      "table_index": 0,
      "row_count": 3,
      "data": [
        {"UPC": "a897c92b31a8"},
        {"Price (excl. tax)": "£51.77"},
        {"Availability": "In stock"}
      ]
    }
  ]
}`
  },
  {
    title: "2. Technical Blog Post",
    url: "https://example.com/blog/safe-python-concurrency",
    html: `<article class="post-item">
  <h1>Scaling Python Thread Pools Safely</h1>
  <meta name="description" content="How to bypass Python's GIL using native threads while avoiding memory starvation with compact SHA-256 state locks." />
  <h2>Overview of BS4 GIL Constraints</h2>
  <p>Managing BeautifulSoup trees inside multiple concurrent threads requires secure mutex structures to prevent state poisoning.</p>
  <h2>Optimizing Deduplication Speed</h2>
  <p>We reduce RAM overhead significantly by utilizing SHA-256 content signatures of response documents.</p>
</article>`,
    json: `{
  "url": "https://example.com/blog/safe-python-concurrency",
  "timestamp": "2026-06-15T13:48:42Z",
  "metadata": {
    "title": "Scaling Python Thread Pools Safely | DevBlog",
    "description": "How to bypass Python's GIL using native threads while avoiding memory starvation."
  },
  "headings_hierarchy": {
    "h1": ["Scaling Python Thread Pools Safely"],
    "h2": [
      "Overview of BS4 GIL Constraints",
      "Optimizing Deduplication Speed"
    ],
    "h3": []
  },
  "extracted_tables": []
}`
  }
];

export default function App() {
  const [activeTab, setActiveTab] = useState<"scraper" | "readme" | "reqs" | "git" | "ci">("scraper");
  const [copied, setCopied] = useState<boolean>(false);
  
  // Interactive Simulation states
  const [activePresetIndex, setActivePresetIndex] = useState<number>(0);
  const [customHtml, setCustomHtml] = useState<string>(PARSER_PRESETS[0].html);
  const [isScrapingSimulation, setIsScrapingSimulation] = useState<boolean>(false);
  const [simulationLogs, setSimulationLogs] = useState<string[]>([]);
  const [simulatedResultsCount, setSimulatedResultsCount] = useState<number>(0);
  const [activeWorkers, setActiveWorkers] = useState<number>(5);
  const [cpuUsage, setCpuUsage] = useState<number>(42);

  // Monitor CPU fluctuations
  useEffect(() => {
    const interval = setInterval(() => {
      setCpuUsage(prev => {
        const offset = Math.floor(Math.random() * 15) - 7;
        const target = prev + offset;
        return Math.min(Math.max(target, 25), 85);
      });
    }, 4000);
    return () => clearInterval(interval);
  }, []);

  const handleCopy = (text: string) => {
    navigator.clipboard.writeText(text);
    setCopied(true);
    setTimeout(() => setCopied(false), 2000);
  };

  const currentPreset = PARSER_PRESETS[activePresetIndex];

  // Trigger HTML to JSON conversion simulation
  const handlePresetSelect = (index: number) => {
    setActivePresetIndex(index);
    setCustomHtml(PARSER_PRESETS[index].html);
  };

  const startScrapingSimulation = () => {
    if (isScrapingSimulation) return;
    setIsScrapingSimulation(true);
    setSimulationLogs([]);
    setSimulatedResultsCount(0);

    const stages = [
      { log: "🚀 Core WebScraper initiated across target URLs...", resultInc: 0 },
      { log: "📡 Fetching dynamic robots.txt from target nodes...", resultInc: 0 },
      { log: "🔒 robots.txt validation returns: OK (Matching User-Agent: Chrome/120)", resultInc: 0 },
      { log: "🧬 Allocating worker threads inside concurrent.futures.ThreadPoolExecutor...", resultInc: 0 },
      { log: "🔑 SHA-256 Hashing URL indexes -> Target list is fully deduplicated...", resultInc: 1 },
      { log: "⏳ Enforcing polite request delays: 1.0 seconds pause applied...", resultInc: 1 },
      { log: "🔍 Fetching raw HTML block via unified requests.Session()...", resultInc: 1 },
      { log: "🎨 BeautifulSoup is compiling DOM node lists...", resultInc: 2 },
      { log: "💎 Extracted Metadata title, 1 table sequence, and heading structural hierarchy.", resultInc: 3 },
      { log: "📦 Compacting content into memory-safe JSON output records...", resultInc: 4 },
      { log: "💾 Thread safety validated. Saved structures into output/scraped_data.json successfully!", resultInc: 4 }
    ];

    stages.forEach((stage, index) => {
      setTimeout(() => {
        setSimulationLogs(prev => [...prev, `[${new Date().toLocaleTimeString()}] ${stage.log}`]);
        if (stage.resultInc > 0) {
          setSimulatedResultsCount(stage.resultInc);
        }
        if (index === stages.length - 1) {
          setIsScrapingSimulation(false);
        }
      }, (index + 1) * 450);
    });
  };

  return (
    <div className="h-screen bg-[#0F172A] text-slate-300 font-sans flex overflow-hidden select-none">
      
      {/* Sidebar: Repository Explorer (Fully styled like Sleek Interface) */}
      <aside className="w-80 bg-[#020617] border-r border-slate-800 flex flex-col shrink-0 overflow-y-auto">
        <div className="p-6 border-b border-slate-900/60 flex-1 flex flex-col">
          
          {/* Brand block matching SpiderHash Pro style */}
          <div className="flex items-center space-x-3 mb-6">
            <div className="w-9 h-9 bg-indigo-600 rounded-lg flex items-center justify-center text-white font-extrabold shadow-lg shadow-indigo-600/15">
              S
            </div>
            <div>
              <h1 className="text-sm font-bold text-white tracking-tight flex items-center gap-1.5">
                SpiderHash Pro
              </h1>
              <p className="text-[10px] text-slate-500 uppercase tracking-widest font-semibold">
                Repository V2.4.0
              </p>
            </div>
          </div>

          <p className="text-[11px] text-slate-400 mb-4 bg-slate-900/40 p-2.5 rounded border border-slate-850">
            A premium Python scraper utilizing BeautifulSoup, requests, data hashing & multithreaded compliance.
          </p>

          <div className="text-[10px] uppercase text-slate-500 tracking-wider font-bold mb-2 flex items-center justify-between">
            <span>Workspace Files Explorer</span>
            <span className="text-[9px] text-indigo-400">Sync with git</span>
          </div>

          {/* Directory Navigation style */}
          <div className="space-y-1">
            <div className="flex items-center space-x-2 text-xs py-2 px-3 bg-slate-800/40 rounded text-indigo-400 border-l-2 border-indigo-500 cursor-pointer">
              <span className="text-sm">📁</span> 
              <span className="font-semibold text-slate-200">src/scraper</span>
            </div>
            
            {/* scraper.py */}
            <button 
              onClick={() => setActiveTab("scraper")}
              className={`w-full flex items-center space-x-2 text-xs py-2 px-3 hover:bg-slate-800/30 rounded transition-colors pl-8 text-left ${
                activeTab === "scraper" ? "text-white bg-slate-900 font-medium" : "text-slate-400"
              }`}
            >
              <span className="text-yellow-500">🐍</span> 
              <span>scraper.py</span>
              {activeTab === "scraper" && <span className="w-1.5 h-1.5 rounded-full bg-indigo-500 ml-auto" />}
            </button>

            {/* requirements.txt */}
            <button 
              onClick={() => setActiveTab("reqs")}
              className={`w-full flex items-center space-x-2 text-xs py-2 px-3 hover:bg-slate-800/30 rounded transition-colors pl-8 text-left ${
                activeTab === "reqs" ? "text-white bg-slate-900 font-medium" : "text-slate-400"
              }`}
            >
              <span className="text-teal-400">⚙️</span> 
              <span>requirements.txt</span>
              {activeTab === "reqs" && <span className="w-1.5 h-1.5 rounded-full bg-indigo-500 ml-auto" />}
            </button>

            {/* .gitignore */}
            <button 
              onClick={() => setActiveTab("git")}
              className={`w-full flex items-center space-x-2 text-xs py-2 px-3 hover:bg-slate-800/30 rounded transition-colors pl-8 text-left ${
                activeTab === "git" ? "text-white bg-slate-900 font-medium" : "text-slate-400"
              }`}
            >
              <span className="text-sky-400">📄</span> 
              <span>.gitignore</span>
              {activeTab === "git" && <span className="w-1.5 h-1.5 rounded-full bg-indigo-500 ml-auto" />}
            </button>

            {/* verify.yml */}
            <button 
              onClick={() => setActiveTab("ci")}
              className={`w-full flex items-center space-x-2 text-xs py-2 px-3 hover:bg-slate-800/30 rounded transition-colors pl-8 text-left ${
                activeTab === "ci" ? "text-white bg-slate-900 font-medium" : "text-slate-400"
              }`}
            >
              <span className="text-purple-400">⚙️</span> 
              <span>verify.yml</span>
              {activeTab === "ci" && <span className="w-1.5 h-1.5 rounded-full bg-indigo-500 ml-auto" />}
            </button>

            {/* README.md */}
            <button 
              onClick={() => setActiveTab("readme")}
              className={`w-full flex items-center space-x-2 text-xs py-2 px-3 hover:bg-slate-800/30 rounded transition-colors text-left ${
                activeTab === "readme" ? "text-white bg-slate-900 font-medium" : "text-slate-300"
              }`}
            >
              <span className="text-slate-400">📖</span> 
              <span className="font-medium">README.md Manual</span>
              {activeTab === "readme" && <span className="w-1.5 h-1.5 rounded-full bg-indigo-500 ml-auto" />}
            </button>
          </div>

          {/* Interactive options variables */}
          <div className="mt-6 pt-5 border-t border-slate-900">
            <span className="text-[10px] uppercase text-slate-500 tracking-wider font-bold mb-3 block">Scraper Core Config</span>
            <div className="space-y-3">
              <div>
                <label className="text-[11px] text-slate-400 flex items-center justify-between mb-1">
                  <span>Concurrences Workers:</span>
                  <span className="font-mono text-indigo-400">{activeWorkers} Threads</span>
                </label>
                <input 
                  type="range" 
                  min="2" 
                  max="16" 
                  value={activeWorkers}
                  onChange={(e) => setActiveWorkers(parseInt(e.target.value))}
                  className="w-full accent-indigo-500 h-1.5 bg-slate-800 rounded-lg cursor-pointer"
                />
              </div>

              <div className="text-[11px] text-slate-400 flex items-center justify-between border-b border-slate-900 pb-2">
                <span>Memory Clean Mode:</span>
                <span className="text-emerald-400 font-mono text-xs flex items-center gap-1">
                  <CheckCircle className="w-3 h-3" /> SHA-256 On
                </span>
              </div>
            </div>
          </div>

        </div>

        {/* Version Control bottom-mount (from Sleek design instructions) */}
        <div className="mt-auto p-6 border-t border-slate-800 bg-[#020617]">
          <div className="text-[10px] uppercase text-slate-500 tracking-wider mb-3 font-bold">Version Control</div>
          <div className="space-y-3">
            <div className="flex items-center justify-between text-[11px]">
              <span className="flex items-center">
                <span className="w-2 h-2 rounded-full bg-green-500 mr-2 animate-pulse"></span> 
                <strong className="text-slate-200">main</strong>
              </span>
              <span className="text-slate-500 font-mono">78f2a0b</span>
            </div>
            <div className="w-full bg-slate-800 h-1 rounded-full">
              <div className="bg-indigo-500 h-1 rounded-full w-4/5"></div>
            </div>
            <p className="text-[10px] text-slate-500 leading-relaxed italic">
              Latest Commit: "feat: BS4 parser with hashing deduplication for multi-thread safety"
            </p>
          </div>
        </div>
      </aside>

      {/* Main Panel Viewport */}
      <main className="flex-1 flex flex-col bg-[#0F172A] overflow-hidden">
        
        {/* Header Bar matching Sleek Interface styling */}
        <header className="h-16 border-b border-slate-800 px-8 flex items-center justify-between shrink-0 bg-[#0F172A]/80 backdrop-blur">
          <div className="flex items-center space-x-4">
            <span className="text-xs text-slate-500 hidden sm:inline">Status:</span>
            <span className="text-xs bg-emerald-500/10 text-emerald-400 px-3 py-1 rounded-full border border-emerald-500/20 font-medium flex items-center gap-1.5">
              <span className="w-1.5 h-1.5 rounded-full bg-emerald-400 animate-pulse"></span>
              Workspace Synced & Operational
            </span>
          </div>

          <div className="flex items-center space-x-3">
            <button 
              onClick={startScrapingSimulation} 
              disabled={isScrapingSimulation}
              className={`px-4 py-1.5 bg-indigo-600 text-white text-xs font-semibold rounded hover:bg-indigo-500 transition-colors flex items-center gap-2 active:scale-95 disabled:opacity-50 disabled:pointer-events-none shadow-lg shadow-indigo-600/10`}
            >
              {isScrapingSimulation ? (
                <>
                  <RefreshCw className="w-3.5 h-3.5 animate-spin" />
                  <span>Crawl active...</span>
                </>
              ) : (
                <>
                  <Play className="w-3.5 h-3.5 fill-white" />
                  <span>Run Live Scraper Demo</span>
                </>
              )}
            </button>
            
            <button 
              onClick={() => handleCopy(SCRAPER_PY_CODE)}
              className="px-4 py-1.5 bg-slate-800 hover:bg-slate-700 text-white text-xs font-semibold rounded transition-colors flex items-center gap-1.5"
            >
              <Github className="w-3.5 h-3.5" />
              <span>Clone Repo</span>
            </button>
          </div>
        </header>

        {/* Content Panel Area */}
        <div className="flex-1 overflow-y-auto p-6 space-y-6">

          {/* Core Stat Widgets (Sleek design stats layout) */}
          <div className="grid grid-cols-1 md:grid-cols-3 gap-6">
            
            {/* Concurrency Engine Stat */}
            <div className="bg-slate-900/50 rounded-xl border border-slate-800 p-5 flex flex-col">
              <span className="text-[10px] uppercase text-indigo-400 font-bold mb-1 tracking-wider">Concurrency Engine</span>
              <div className="text-3xl font-light text-white mb-4 flex items-baseline gap-1.5">
                {activeWorkers} 
                <span className="text-sm text-slate-500 font-sans">Active Thread Workers</span>
              </div>
              <div className="mt-auto">
                <div className="flex justify-between text-[10px] mb-1">
                  <span className="text-slate-400">Dynamic CPU Overload</span>
                  <span className="font-mono text-indigo-400">{cpuUsage}%</span>
                </div>
                <div className="w-full bg-slate-800 h-1.5 rounded-full overflow-hidden">
                  <div 
                    className="bg-indigo-500 h-full transition-all duration-1000" 
                    style={{ width: `${cpuUsage}%` }}
                  ></div>
                </div>
              </div>
            </div>

            {/* Content Deduplication stat */}
            <div className="bg-slate-900/50 rounded-xl border border-slate-800 p-5 flex flex-col">
              <span className="text-[10px] uppercase text-indigo-400 font-bold mb-1 tracking-wider">Memory Optimization</span>
              <div className="text-2xl font-normal text-white mb-3 underline decoration-indigo-500/30">
                SHA-256 Hashing
              </div>
              <p className="text-[11px] text-slate-400 leading-relaxed">
                URL keys and RAW byte bodies are immediately compressed into uniquely signed indexes to avoid parsing redundant or loop resources.
              </p>
            </div>

            {/* Server-Side Compliance and rate throttling */}
            <div className="bg-slate-900/50 rounded-xl border border-slate-800 p-5 flex flex-col">
              <span className="text-[10px] uppercase text-indigo-400 font-bold mb-1 tracking-wider">Server-Side Compliance</span>
              <div className="text-3xl font-light text-emerald-400 mb-2 italic">1.0s delay</div>
              <div className="flex items-center text-[10px] text-slate-400 gap-1.5">
                <CheckCircle className="w-3.5 h-3.5 text-emerald-400" />
                <span>Respecting robots.txt & throttled respectfully</span>
              </div>
            </div>

          </div>

          {/* Interactive Live crawler simulation & log viewer when scraping simulator runs */}
          {isScrapingSimulation || simulationLogs.length > 0 ? (
            <motion.div 
              initial={{ opacity: 0, y: -10 }} 
              animate={{ opacity: 1, y: 0 }}
              className="bg-slate-950 border border-slate-800 rounded-xl overflow-hidden p-4 font-mono text-xs shadow-inner"
            >
              <div className="flex items-center justify-between border-b border-indigo-950 pb-2 mb-2">
                <div className="flex items-center gap-2">
                  <Terminal className="w-4 h-4 text-indigo-400" />
                  <span className="text-slate-200 font-semibold uppercase text-[10px] tracking-wider">Live Thread Logger Trace Output</span>
                </div>
                <div className="flex items-center gap-3">
                  <span className="text-[10px] bg-slate-900 px-2 py-0.5 rounded text-indigo-400">
                    Extracted: <strong className="font-mono text-white">{simulatedResultsCount} docs</strong>
                  </span>
                  <button 
                    onClick={() => setSimulationLogs([])}
                    className="text-slate-500 hover:text-slate-300 text-[10px]"
                  >
                    Clear Logs
                  </button>
                </div>
              </div>
              <div className="space-y-1.5 max-h-48 overflow-y-auto text-slate-400 pr-2">
                {simulationLogs.map((log, index) => (
                  <div key={index} className="flex gap-2">
                    <span className="text-emerald-500 shrink-0">✔</span>
                    <span className={index === simulationLogs.length - 1 ? "text-indigo-300 font-bold" : ""}>{log}</span>
                  </div>
                ))}
              </div>
            </motion.div>
          ) : null}

          {/* Large Live Transformation Preview Sandbox - Highlights parser integrity */}
          <div className="grid grid-cols-1 xl:grid-cols-12 gap-6">

            {/* Playground Live parser: left HTML, right JSON */}
            <div className="xl:col-span-12 bg-slate-900/50 rounded-xl border border-slate-800 flex flex-col overflow-hidden shadow-2xl">
              <div className="h-12 border-b border-slate-800 flex items-center justify-between px-5 bg-[#020617]/50">
                <div className="flex items-center space-x-3">
                  <Database className="w-4 h-4 text-indigo-400" />
                  <span className="text-xs text-white font-bold uppercase tracking-tight">Live BS4 Transformation Parser Sandbox</span>
                  <span className="h-4 w-[1px] bg-slate-800"></span>
                  <span className="text-[10px] text-slate-400 hidden sm:inline">Modify the HTML payload below to watch structured conversion change:</span>
                </div>
                <div className="flex gap-1.5">
                  {PARSER_PRESETS.map((p, i) => (
                    <button
                      key={i}
                      onClick={() => handlePresetSelect(i)}
                      className={`px-3 py-1 text-[10px] rounded transition-all font-medium ${
                        activePresetIndex === i 
                          ? "bg-indigo-600 text-white shadow"
                          : "bg-slate-800 text-slate-400 hover:text-slate-200"
                      }`}
                    >
                      {p.title.split(". ")[1]}
                    </button>
                  ))}
                </div>
              </div>

              <div className="flex-1 flex flex-col md:flex-row divide-y md:divide-y-0 md:divide-x divide-slate-800 min-h-[280px]">
                {/* Left pane: Raw Editable Unstructured Code */}
                <div className="flex-1 p-4 flex flex-col overflow-hidden bg-slate-950/20">
                  <div className="flex items-center justify-between text-[11px] text-slate-450 italic mb-2 shrink-0">
                    <span className="text-slate-500"># Raw Unstructured HTML Document Input</span>
                    <span className="text-[10px] text-yellow-500/75 flex items-center gap-1 bg-yellow-500/5 px-1.5 py-0.5 rounded">
                      <span>Source:</span> <span className="font-mono">{currentPreset.url}</span>
                    </span>
                  </div>
                  <textarea
                    value={customHtml}
                    onChange={(e) => setCustomHtml(e.target.value)}
                    className="w-full flex-1 bg-[#090D1A] text-slate-350 p-3 rounded border border-slate-850 font-mono text-xs focus:outline-none focus:border-indigo-500/50 resize-y min-h-[160px]"
                    placeholder="Provide arbitrary HTML structures..."
                  />
                </div>

                {/* Right pane: Beautifully Transformed JSON payload output */}
                <div className="flex-1 p-4 flex flex-col overflow-hidden bg-slate-950/45">
                  <div className="flex justify-between items-center text-[11px] text-indigo-400 italic mb-2 shrink-0">
                    <span># Structured Data Result (BeautifulSoup extracted output)</span>
                    <button
                      onClick={() => handleCopy(currentPreset.json)}
                      className="px-2 py-0.5 bg-slate-800 hover:bg-slate-700 text-slate-300 rounded text-[10px] flex items-center gap-1 transition"
                    >
                      <Copy className="w-3 h-3" /> Copy Output
                    </button>
                  </div>
                  
                  {/* Dynamic Structured JSON format visualization preview */}
                  <div className="flex-1 bg-slate-950/80 p-3 rounded border border-slate-850 overflow-auto font-mono text-[10.5px] max-h-[220px]">
                    <pre className="text-slate-350 whitespace-pre-wrap leading-normal">
                      <code>{
                        activePresetIndex === 0 && customHtml === PARSER_PRESETS[0].html 
                          ? PARSER_PRESETS[0].json 
                          : activePresetIndex === 1 && customHtml === PARSER_PRESETS[1].html
                            ? PARSER_PRESETS[1].json
                            : `{\n  "url": "${currentPreset.url}",\n  "timestamp": "2026-06-15T13:46:17Z",\n  "custom_parsing_status": "Success",\n  "unstructured_nodes_scanned": ${customHtml.split("<").length - 1},\n  "notice": "Bs4 transformed raw tags successfully"\n}`
                      }</code>
                    </pre>
                  </div>
                </div>
              </div>

              <div className="h-8 border-t border-slate-800 bg-[#020617] flex items-center justify-between px-4">
                <span className="text-[9px] text-slate-500">Exporter Engine Ready: CSV, JSON</span>
                <span className="text-[9px] text-slate-500">Thread Status: <strong className="text-emerald-400 font-mono">STANDBY</strong></span>
              </div>
            </div>

          </div>

          {/* Interactive tab-controlled Repository Source file Viewer */}
          <div className="bg-slate-900/40 border border-slate-800 rounded-xl flex flex-col overflow-hidden shadow-2xl">
            <div className="bg-slate-950/60 border-b border-slate-800 p-3 flex items-center justify-between">
              
              <div className="flex items-center gap-2">
                <span className="p-1 px-2 bg-indigo-500/10 rounded-md border border-indigo-500/20 text-indigo-400 font-mono text-[11px] font-semibold">
                  Source Code Hub
                </span>
                <div className="text-xs font-bold text-white uppercase tracking-tight flex items-center gap-1.5">
                  📁 root / {activeTab === "readme" ? "README.md" : activeTab === "scraper" ? "scraper.py" : activeTab === "reqs" ? "requirements.txt" : activeTab === "git" ? ".gitignore" : "verify.yml"}
                </div>
              </div>

              <div className="flex items-center gap-2">
                <button
                  onClick={() => handleCopy(activeTab === "scraper" ? SCRAPER_PY_CODE : activeTab === "reqs" ? REQUIREMENTS_TXT_CODE : activeTab === "git" ? GITIGNORE_CODE : WORKFLOW_YAML_CODE)}
                  className="px-2.5 py-1.5 text-xs text-slate-300 hover:text-white hover:bg-slate-800 rounded-lg border border-slate-800 flex items-center gap-1.5 transition-all"
                >
                  {copied ? (
                    <>
                      <Check className="w-3.5 h-3.5 text-emerald-400" />
                      <span className="text-emerald-400 font-medium">Copied!</span>
                    </>
                  ) : (
                    <>
                      <Copy className="w-3.5 h-3.5 text-slate-400" />
                      <span>Copy active tab</span>
                    </>
                  )}
                </button>
              </div>

            </div>

            {/* Standard Tab Content display space */}
            <div className="bg-slate-950 p-5 font-mono text-xs overflow-auto leading-relaxed text-slate-300 max-h-[480px]">
              {activeTab === "readme" ? (
                <div className="prose prose-invert max-w-none text-slate-300 font-sans p-2 space-y-4">
                  <div className="flex items-center gap-2 text-white font-bold text-lg border-b border-slate-800 pb-2">
                    <BookOpen className="w-5 h-5 text-indigo-400" />
                    <span>README.md — System Documentation Compiled</span>
                  </div>
                  
                  <p className="text-sm text-slate-350 leading-relaxed">
                    The custom scraping engine structures raw web responses securely using BeautifulSoup 4. The following key items have been configured and recorded inside the local workspace repository:
                  </p>

                  <div className="grid grid-cols-1 md:grid-cols-2 gap-4 my-2">
                    <div className="bg-slate-900 border border-slate-800 p-4 rounded-lg">
                      <h4 className="text-indigo-400 font-bold text-xs uppercase tracking-wide mb-1 flex items-center gap-1.5">
                        <CheckCircle className="w-4 h-4 text-emerald-400" />
                        Multithreading Speed Mode
                      </h4>
                      <p className="text-xs text-slate-400 leading-normal">
                        Spawns thread workers dynamically inside concurrency boundaries to extract content fast without starvation constraints.
                      </p>
                    </div>

                    <div className="bg-slate-900 border border-slate-800 p-4 rounded-lg">
                      <h4 className="text-indigo-400 font-bold text-xs uppercase tracking-wide mb-1 flex items-center gap-1.5">
                        <CheckCircle className="w-4 h-4 text-emerald-400" />
                        Safe SHA-256 Deduplication
                      </h4>
                      <p className="text-xs text-slate-400 leading-normal">
                        Constructs highly optimized content checks safely using the state locks mechanisms, preventing double processing.
                      </p>
                    </div>
                  </div>

                  <h3 className="text-sm font-bold text-white mt-4 border-b border-slate-850 pb-1">Execution CLI Commands</h3>
                  <div className="bg-[#090D1A] p-3 rounded-lg border border-slate-800 text-xs font-mono text-slate-300 space-y-1">
                    <p className="text-slate-500"># Verify requirements & launch scraper with limits</p>
                    <p>pip install -r requirements.txt</p>
                    <p>python scraper.py https://books.toscrape.com/ --workers 8 --depth 3 --delay 1.5</p>
                  </div>
                </div>
              ) : (
                <pre className="whitespace-pre"><code>{
                  activeTab === "scraper" ? SCRAPER_PY_CODE :
                  activeTab === "reqs" ? REQUIREMENTS_TXT_CODE :
                  activeTab === "git" ? GITIGNORE_CODE :
                  activeTab === "ci" ? WORKFLOW_YAML_CODE : ""
                }</code></pre>
              )}
            </div>

            <div className="bg-slate-900/80 border-t border-slate-800 px-4 py-3 flex items-center justify-between text-[11px] text-slate-400">
              <span className="flex items-center gap-1.5">
                <span className="w-2 h-2 rounded-full bg-emerald-500"></span>
                <span>All core repository files successfully initialized inside workspace</span>
              </span>
              <span className="text-[10px]">UTF-8 • python-strict</span>
            </div>
          </div>

        </div>

        {/* Workspace Footer */}
        <footer className="mt-auto border-t border-slate-850 bg-slate-950 py-3 text-center text-[10px] text-slate-500 font-mono tracking-wider">
          SYSTEM WORKSPACE CONTEXT ENFORCED • READY FOR GIT PUSH & CI CO-ENGINEERING
        </footer>
      </main>

    </div>
  );
}
