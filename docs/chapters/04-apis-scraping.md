# 4. Collecting data: APIs and web scraping

!!! abstract "What you will learn"
    - The main ways to get data from the internet, and which to try first.
    - How the web works underneath: requests, responses, status codes and JSON.
    - How to collect data from web APIs with Python: parameters, API keys and pages of results.
    - How to make data collection reliable: timeouts, retries, rate limits and saving raw responses.
    - How to make thousands of requests in parallel without overloading a server.
    - How to scrape websites that have no API, including pages built with JavaScript.
    - The rules, ethics and law of web scraping.

So far, we have used data that someone had already prepared as a file. In real projects, you often have to **collect** the data yourself, from websites and online services. Collecting is the first step of every project (Chapter 1, section 1.6), and if it is done badly, everything after it suffers.

## 4.1 Four ways to get data from the internet

| Way | What it is | Example |
|---|---|---|
| **Bulk download** | A ready-made file you download whole | The New York taxi Parquet files, CHIRPS rainfall files |
| **API** | A service that answers requests from programs, usually in JSON | World Bank indicators, Open-Meteo weather, Wikipedia |
| **Web scraping** | Reading the web pages made for humans and extracting the data | A list of prices on a shop website |
| **Stream** | A connection that keeps sending new events | Live Wikipedia edits (Chapter 9) |

**Try them in this order:** bulk download first, then an API, then scraping as a last resort.

- A bulk file is the simplest and kindest to the provider.
- An API is designed for programs. It is stable, documented and usually allowed.
- Scraping depends on the exact layout of a page. When the website changes its design, your scraper breaks. It may also be against the website's rules.

## 4.2 How the web works, in five minutes

Every time your browser opens a page, it sends a **request** to a server, and the server sends back a **response**. Python does exactly the same thing.

```mermaid
sequenceDiagram
    participant P as Your Python program
    participant S as Server (api.worldbank.org)
    P->>S: GET /v2/country/RWA/indicator/SP.POP.TOTL?format=json
    S-->>P: 200 OK + JSON data
```

**A request** has:

- a **method**: `GET` to read data (almost everything in this chapter), `POST` to send data;
- a **URL**: the address, such as `https://api.worldbank.org/v2/country/RWA/indicator/SP.POP.TOTL`;
- **parameters**: options after the `?`, such as `?format=json&date=2000:2024`;
- **headers**: extra information, such as who you are (`User-Agent`) or your API key.

**A response** has:

- a **status code**: a number that says whether it worked;
- **headers**: information about the response;
- a **body**: the content, usually JSON for APIs and HTML for web pages.

### Status codes you will meet

| Code | Meaning | What to do |
|---|---|---|
| 200 | OK | Read the data |
| 301, 302 | Moved to another address | `requests` follows these automatically |
| 400 | Bad request: something is wrong with your parameters | Check the documentation and your URL |
| 401, 403 | Not allowed: missing or wrong key, or access forbidden | Check your API key; do not try to get around it |
| 404 | Not found | Check the address |
| 429 | Too many requests: you are going too fast | Wait, then slow down (section 4.5) |
| 500, 502, 503 | The server has a problem | Wait a little and try again |

A simple rule: codes starting with **2** mean success, **4** means *you* made a mistake, **5** means *the server* has a problem.

### JSON

Most APIs answer in **JSON**, a text format made of lists `[...]` and dictionaries `{...}`. It maps directly to Python lists and dictionaries:

```json
{"country": "Rwanda", "year": 2023, "population": 14094683, "districts": ["Gasabo", "Huye"]}
```

## 4.3 Your first API call

We use the `requests` library. Our first source is the **World Bank API**: it is free, needs no key, and covers every African country.

```python
import requests

url = "https://api.worldbank.org/v2/country/RWA/indicator/SP.POP.TOTL"   # Rwanda, total population
params = {
    "format": "json",       # the default answer is XML, so we ask for JSON
    "date": "2000:2024",    # years 2000 to 2024
    "per_page": 100,        # up to 100 results per page
}

response = requests.get(url, params=params, timeout=30)   # never wait forever
response.raise_for_status()                               # stop with an error if the code is not 2xx

data = response.json()          # turn the JSON text into Python lists and dictionaries
metadata, records = data        # the World Bank sends [information about pages, the actual data]

print(metadata)                 # e.g. {'page': 1, 'pages': 1, 'per_page': 100, 'total': 25, ...}
print(records[0])               # one year of data
```

**Line by line:**

- `params` is a dictionary. `requests` turns it into `?format=json&date=2000:2024&per_page=100` for you, and handles special characters correctly.
- `timeout=30` means "give up if the server does not answer within 30 seconds". Without it, a silent server could freeze your program forever. **Always set a timeout.**
- `raise_for_status()` turns error codes (404, 500, ...) into a Python error, so you notice them immediately instead of working with an error page.
- The World Bank returns a list of two items: first information about the pages, then the records themselves.

### From JSON to a table

API answers are often **nested**: dictionaries inside dictionaries. `pd.json_normalize` flattens them into columns:

```python
import pandas as pd

df = pd.json_normalize(records)
print(df.columns.tolist())
# ['countryiso3code', 'date', 'value', ..., 'indicator.id', 'indicator.value', 'country.id', 'country.value']

df = (df.rename(columns={"country.value": "country", "indicator.id": "indicator"})
        [["country", "indicator", "date", "value"]]
        .assign(date=lambda d: d.date.astype(int)))   # years arrive as text, e.g. "2023"
print(df.head())
```

Nested fields such as `{"country": {"id": "RW", "value": "Rwanda"}}` become columns named `country.id` and `country.value`.

### Several countries and indicators at once

Many APIs let you ask for several things in one request. The World Bank separates countries with a semicolon:

```python
EAC = "RWA;KEN;UGA;TZA;BDI;COD;SSD;SOM"     # East African Community members
url = f"https://api.worldbank.org/v2/country/{EAC}/indicator/SP.POP.TOTL"
```

Fewer, bigger requests are faster for you and lighter for the server.

## 4.4 Getting all the pages: pagination

APIs rarely send thousands of results at once. They split them into **pages**, and you must ask for each page in turn. There are three common styles:

| Style | How you ask for the next part | Example |
|---|---|---|
| Page number | `page=1`, `page=2`, ... until the last page | World Bank (`page`, `pages`) |
| Offset and limit | `offset=0&limit=100`, then `offset=100`, ... | Many databases and APIs |
| Cursor or token | The response contains a token; send it back to get the next part | Wikipedia (`continue`), GitHub (a `next` link) |

### Page numbers: the World Bank

```python
def get_all_pages(url, params):
    """Collect every page of a World Bank API answer into one list."""
    params = {**params, "format": "json", "per_page": 1000}   # copy, then add our settings
    all_records = []
    page = 1
    while True:
        r = requests.get(url, params={**params, "page": page}, timeout=30)
        r.raise_for_status()
        metadata, records = r.json()
        all_records.extend(records or [])        # an empty page can come back as None
        if page >= metadata["pages"]:            # stop after the last page
            break
        page += 1
    return all_records

records = get_all_pages(
    "https://api.worldbank.org/v2/country/all/indicator/NY.GDP.PCAP.CD",   # GDP per person, all countries
    {"date": "2000:2024"},
)
print(len(records), "records")
```

**How the loop ends:** the first page tells us how many pages exist (`metadata["pages"]`). We keep asking until we reach that number.

### Cursor tokens: Kinyarwanda Wikipedia

Wikipedia's API does not use page numbers. Each answer includes a `continue` section, and you send it back to get the next batch:

```python
def all_article_titles(lang="rw"):
    """List every article title on one Wikipedia, 500 at a time."""
    url = f"https://{lang}.wikipedia.org/w/api.php"
    params = {
        "action": "query", "list": "allpages", "apnamespace": 0,   # namespace 0 = articles
        "aplimit": 500, "format": "json",
    }
    headers = {"User-Agent": "AIMS-BDA-course/1.0 (student lab; you@aims.ac.rw)"}
    titles = []
    while True:
        r = requests.get(url, params=params, headers=headers, timeout=30)
        r.raise_for_status()
        data = r.json()
        titles += [page["title"] for page in data["query"]["allpages"]]
        if "continue" not in data:          # no token means this was the last batch
            break
        params.update(data["continue"])     # send the token back to get the next batch
    return titles

titles = all_article_titles("rw")
print(len(titles), "articles on Kinyarwanda Wikipedia")
```

**About the User-Agent header:** Wikimedia asks every program to say who it is and how to contact its owner. Many servers block requests with no User-Agent, or with the default one. Being identifiable is also simply polite.

GitHub's API puts the address of the next page in a header. `requests` reads it for you: `r.links.get("next", {}).get("url")` gives the next address, or nothing on the last page.

## 4.5 API keys, rate limits and reliability

### API keys

Many APIs ask you to register and use a personal **API key**, so they know who is calling and can limit each user. Treat a key like a password:

- **never** write it in your code or notebook, because it will end up on GitHub;
- keep it in an **environment variable** (or a `.env` file listed in `.gitignore`) and read it from there.

```python
import os
import requests

key = os.environ["OPENAQ_API_KEY"]      # set it once in your terminal: export OPENAQ_API_KEY=...

# OpenAQ (air quality) expects the key in a header. Check the provider's documentation for the exact name.
r = requests.get(
    "https://api.openaq.org/v3/locations",
    params={"coordinates": "-1.9441,30.0619", "radius": 25000},   # stations within 25 km of Kigali
    headers={"X-API-Key": key},
    timeout=30,
)
```

### Rate limits

Servers limit how many requests each user can make, for example "10 per second" or "10,000 per day". If you go faster, you get a **429 Too Many Requests** answer, and repeated abuse can get you blocked. Read the limits in the documentation **before** you start.

### Retries with a growing pause

Networks fail now and then, and servers have bad moments. Your collector should retry, but wait longer after each failure. This is called **exponential backoff**: wait 1 second, then 2, then 4, then 8. It gives a struggling server time to recover instead of hitting it again immediately.

`requests` can do this for you through a **Session**:

```python
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

def make_session(user_agent="AIMS-BDA-course/1.0 (you@aims.ac.rw)"):
    retry = Retry(
        total=5,                                     # at most 5 retries
        backoff_factor=1,                            # wait about 1, 2, 4, 8, 16 seconds
        status_forcelist=[429, 500, 502, 503, 504],  # retry on these codes
        respect_retry_after_header=True,             # if the server says "wait 30 s", obey it
        allowed_methods=["GET"],                     # only retry safe, read-only requests
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers["User-Agent"] = user_agent       # sent with every request
    return session

session = make_session()
r = session.get("https://api.worldbank.org/v2/country/RWA?format=json", timeout=30)
```

A Session has a second benefit: it reuses the same connection for many requests, which is noticeably faster than opening a new one each time.

### Save the raw answers first

Before you clean anything, **save exactly what the server sent you**, with the date you collected it. This is the **bronze layer** from Chapter 12.

```python
import json
import pathlib
from datetime import date, datetime, timezone

def save_raw(source, name, payload):
    """Save one raw API answer as JSON, in a folder per source and collection date."""
    folder = pathlib.Path("data/bronze") / f"source={source}" / f"ingest_date={date.today()}"
    folder.mkdir(parents=True, exist_ok=True)
    record = {
        "collected_at": datetime.now(timezone.utc).isoformat(),   # when we collected it
        "payload": payload,                                       # exactly what the server sent
    }
    (folder / f"{name}.json").write_text(json.dumps(record))

save_raw("worldbank", "gdp_per_capita_page1", records)
```

Why bother?

- If your cleaning code has a bug, you fix it and re-run it on the saved files, without calling the API again.
- APIs change their data. Old values are corrected, and some disappear. Your saved copy records what you actually used.
- If your collector stops halfway, it can skip the files that already exist and continue where it stopped.

## 4.6 Many requests in parallel, politely

Suppose you need 100,000 requests and each takes 0.5 seconds. One after another, that is

\[
100{,}000 \times 0.5 \text{ s} = 50{,}000 \text{ s} \approx 14 \text{ hours}.
\]

Most of that time your program is just **waiting** for the server. Remember Chapter 2: waiting work is perfect for **threads**. With 10 threads, about 1.4 hours.

But the rate limit sets a hard floor. If the API allows 5 requests per second, the job can never take less than

\[
\frac{100{,}000}{5 \text{ per second}} = 20{,}000 \text{ s} \approx 5.6 \text{ hours},
\]

however many threads you use. **Respect the limit, and plan your collection time around it.**

Here we collect ten years of daily weather for several Rwandan towns from **Open-Meteo**, a free weather API (no key needed for non-commercial use):

```python
import threading
import time
from concurrent.futures import ThreadPoolExecutor

class RateLimiter:
    """Allow at most `per_second` requests per second, shared by all threads."""
    def __init__(self, per_second):
        self.interval = 1 / per_second
        self.lock = threading.Lock()          # only one thread may book a time slot at once
        self.next_time = time.monotonic()

    def wait(self):
        with self.lock:
            now = time.monotonic()
            if now < self.next_time:
                time.sleep(self.next_time - now)              # too early: wait for our slot
            self.next_time = max(now, self.next_time) + self.interval

# Approximate town centres (latitude, longitude)
towns = {
    "Kigali": (-1.944, 30.062), "Huye": (-2.597, 29.739), "Musanze": (-1.500, 29.634),
    "Rubavu": (-1.679, 29.259), "Nyagatare": (-1.298, 30.327), "Rusizi": (-2.485, 28.908),
}

limiter = RateLimiter(per_second=2)          # stay well below the provider's limits
session = make_session()                     # retries and User-Agent, from section 4.5

def fetch_weather(item):
    name, (lat, lon) = item
    limiter.wait()                           # wait for our turn before every request
    r = session.get(
        "https://archive-api.open-meteo.com/v1/archive",
        params={
            "latitude": lat, "longitude": lon,
            "start_date": "2015-01-01", "end_date": "2024-12-31",
            "daily": "precipitation_sum,temperature_2m_max",
            "timezone": "Africa/Kigali",     # daily values require a time zone
        },
        timeout=60,
    )
    r.raise_for_status()
    save_raw("open-meteo", name, r.json())   # bronze first
    return name, r.json()

with ThreadPoolExecutor(max_workers=4) as pool:
    results = dict(pool.map(fetch_weather, towns.items()))

# Turn each answer into a tidy table: one row per town per day
frames = []
for name, answer in results.items():
    daily = pd.DataFrame(answer["daily"])            # columns: time, precipitation_sum, temperature_2m_max
    daily["town"] = name
    frames.append(daily)
weather = pd.concat(frames).rename(columns={"time": "date"})
weather.to_parquet("data/silver/weather_towns.parquet")      # silver: clean and typed
print(weather.groupby("town").precipitation_sum.sum() / 10)  # average yearly rainfall, mm
```

**What to notice:**

- One request covers ten years for one town. Asking for long periods in one go is far better than one request per day.
- All threads share one `RateLimiter`, so together they never exceed 2 requests per second.
- The `lock` makes sure two threads never book the same time slot.

In Chapter 10 you can compare these weather station-style values with CHIRPS satellite rainfall for the same places.

!!! warning "Do not call APIs from inside Spark"
    It is tempting to make API calls inside a Spark job (for example in a UDF). Do not. With 200 tasks running at once, you would send 200 requests at the same moment and break any rate limit. Collect the data with a controlled Python script like the one above, save it as files, then analyse the files with Spark.

## 4.7 Web scraping

When there is no download and no API, you can **scrape**: download web pages and extract the data from their HTML.

### A little HTML

A web page is HTML: text organised into nested **tags**. Tags can have **attributes** such as `class` and `href` (a link).

```html
<article class="product_pod">
  <h3><a href="catalogue/a-light-in-the-attic_1000/index.html" title="A Light in the Attic">A Light in the ...</a></h3>
  <p class="star-rating Three"></p>
  <p class="price_color">£51.77</p>
  <p class="instock availability">In stock</p>
</article>
```

To find the data you need, open the page in your browser, right-click the item and choose **Inspect**. The browser shows the HTML around it. Look for tags and classes that identify the data, such as `p.price_color`.

### Is scraping allowed here? Check robots.txt first

Most websites publish a file called `robots.txt` that says which parts automated programs may visit. Python can read it:

```python
from urllib.robotparser import RobotFileParser

robots = RobotFileParser("https://books.toscrape.com/robots.txt")
robots.read()
print(robots.can_fetch("AIMS-BDA-course", "https://books.toscrape.com/catalogue/page-1.html"))  # True or False
print(robots.crawl_delay("AIMS-BDA-course"))     # a requested pause between requests, if the site sets one
```

If `can_fetch` says `False`, do not scrape that page. `robots.txt` is not the only rule (see section 4.9), but it is the first one to check.

### Scraping a catalogue with BeautifulSoup

We practise on **books.toscrape.com**, a fake bookshop built specifically for people learning to scrape. It has 1,000 books spread over 50 pages.

```python
import re
import time
from urllib.parse import urljoin
from bs4 import BeautifulSoup

session = make_session()                 # from section 4.5
url = "https://books.toscrape.com/catalogue/page-1.html"
books = []

while url:                                       # keep going until there is no "next" page
    r = session.get(url, timeout=30)
    r.raise_for_status()
    soup = BeautifulSoup(r.content, "html.parser")   # give it the raw bytes, so it detects the encoding itself

    for card in soup.select("article.product_pod"):  # one card per book, found by tag and class
        link = card.select_one("h3 a")
        price_text = card.select_one("p.price_color").get_text()     # e.g. "£51.77"
        books.append({
            "title": link["title"],                                   # the full title is in an attribute
            "price_gbp": float(re.sub(r"[^\d.]", "", price_text)),     # keep only digits and the dot
            "rating": card.select_one("p.star-rating")["class"][1],   # "star-rating Three" -> "Three"
            "in_stock": "In stock" in card.select_one("p.availability").get_text(),
            "url": urljoin(url, link["href"]),                        # turn a relative link into a full one
        })

    next_link = soup.select_one("li.next a")                          # the "next" button, if any
    url = urljoin(url, next_link["href"]) if next_link else None
    time.sleep(1)                                                     # be polite: one page per second

df_books = pd.DataFrame(books)
print(len(df_books), "books")                                         # 1000
print(df_books.groupby("rating").price_gbp.mean())
```

**Line by line:**

- `soup.select("article.product_pod")` uses a **CSS selector**: "every `article` tag with class `product_pod`". `select_one` returns just the first match.
- `link["title"]` reads an attribute. The visible text is shortened ("A Light in the ..."), but the `title` attribute holds the full title.
- The rating is stored as a class name, not as text: `class="star-rating Three"`. `["class"]` gives the list `["star-rating", "Three"]`, and we take the second item.
- Links on the page are **relative** (`catalogue/...`). `urljoin` combines them with the current page address to make a full address.
- We pass `r.content` (raw bytes) instead of `r.text`, because this site does not declare its text encoding clearly. With `r.text`, "£" would appear as "Â£".

### Tables are easier: `pd.read_html`

If the data is already in an HTML `<table>`, pandas can read every table on a page in one line:

```python
import io

r = session.get("https://en.wikipedia.org/wiki/Districts_of_Rwanda", timeout=30)
tables = pd.read_html(io.StringIO(r.text))      # a list of DataFrames, one per table on the page
print(len(tables), "tables found")
print(tables[0].head())                         # look through them to find the one you want
```

We download the page with our own session (which sends a proper User-Agent) and then hand the HTML to pandas. `pd.read_html` needs the `lxml` package.

### Pages built with JavaScript

Some pages arrive almost empty, and JavaScript running in the browser fills in the data afterwards. `requests` does not run JavaScript, so your scraper sees an empty page.

**First, look for the hidden API.** Open the browser's developer tools (F12), go to the **Network** tab, filter on "Fetch/XHR", and reload the page. Very often the page loads its data from a JSON address you can call directly with `requests`. That is faster and more reliable than scraping the page.

**If there is no such address,** use a real browser controlled by Python, such as **Playwright**:

```python
# pip install playwright   then, once:   playwright install chromium
from playwright.sync_api import sync_playwright

with sync_playwright() as p:
    browser = p.chromium.launch()                    # a browser with no window
    page = browser.new_page()
    page.goto("https://quotes.toscrape.com/js/")     # a practice page that is built with JavaScript
    page.wait_for_selector("div.quote")              # wait until JavaScript has added the quotes
    html = page.content()                            # the finished HTML
    browser.close()

soup = BeautifulSoup(html, "html.parser")
print([q.get_text() for q in soup.select("div.quote span.text")][:3])
```

A real browser is much slower and heavier than `requests`. Use it only when you must.

### Larger crawls with Scrapy

For thousands of pages, the **Scrapy** framework handles many things for you: parallel downloads, retries, following links, obeying `robots.txt`, automatic slowing down when the server is busy, and saving results.

```python title="books_spider.py"
import scrapy

class BooksSpider(scrapy.Spider):
    name = "books"
    start_urls = ["https://books.toscrape.com/"]
    custom_settings = {
        "ROBOTSTXT_OBEY": True,              # respect robots.txt
        "AUTOTHROTTLE_ENABLED": True,        # slow down automatically if the server slows down
        "DOWNLOAD_DELAY": 1,                 # at least 1 second between requests
        "USER_AGENT": "AIMS-BDA-course/1.0 (you@aims.ac.rw)",
    }

    def parse(self, response):
        for card in response.css("article.product_pod"):
            yield {                                                  # each yield is one result row
                "title": card.css("h3 a::attr(title)").get(),
                "price": card.css("p.price_color::text").get(),
            }
        next_page = response.css("li.next a::attr(href)").get()
        if next_page:
            yield response.follow(next_page, self.parse)            # visit the next page the same way
```

Run it from the terminal, saving one JSON line per book:

```bash
scrapy runspider books_spider.py -O books.jsonl
```

## 4.8 From collection to pipeline

Data collection is rarely done once. Weather, prices and indicators change, so you collect again every day or every month. Organise the work in the layers of Chapter 12:

```mermaid
flowchart LR
    A[APIs and websites] --> B[(Bronze<br/>raw JSON and HTML,<br/>with collection date)]
    B --> C[(Silver<br/>parsed into tables,<br/>cleaned and typed)]
    C --> D[(Gold<br/>indicators, joins<br/>with other data)]
```

Good habits:

- **Raw first:** save the raw JSON or HTML before parsing it. Parsing code changes; raw data can always be parsed again.
- **Safe to re-run:** a collector that is restarted should skip what it already has and not create duplicates.
- **Incremental:** collect only what is new since the last run (for example, only the new month).
- **Logged:** record what was collected, when, how many records, and which requests failed.
- **Watched:** a scraper breaks silently when a website changes its design. Add data quality checks (Chapter 12), for example "today's page returned at least 900 books".

## 4.9 Rules, ethics and the law

Being able to download a page does not mean you are allowed to collect and use its content. Before collecting data, go through this checklist:

1. **Is there an official route?** A bulk download or an API is almost always better than scraping.
2. **What do the terms of use say?** Many websites forbid automated collection, or limit what you may do with the data.
3. **What does robots.txt say?** Respect the parts it closes and any requested delay.
4. **Am I gentle with the server?** Use a low request rate, pause between requests, and collect at quiet times. A small Rwandan or regional website can be knocked offline by a careless scraper.
5. **Do I identify myself?** Use a clear User-Agent with a contact address.
6. **Am I collecting personal data?** Names, phone numbers, photos and social media posts are personal data. Rwanda's Law No. 058/2021 applies to them **even if they were public** (Chapter 13). You need a legal basis, must collect only what you need, and must protect it.
7. **Is the content protected?** Articles, photos and databases may be protected by copyright or database rights. Collecting facts for analysis is different from republishing someone's content.
8. **Never get around protections.** Do not bypass logins, paywalls, CAPTCHAs or blocks. If a website is trying to stop you, stop.

!!! warning "This is not legal advice"
    Rules differ between countries and websites, and they change. For a research project, check with your supervisor and your institution's ethics committee before collecting data, especially personal data.

## Lab 4: Collecting data from APIs and websites

!!! example "Lab notebook"
    Work through this lab in the notebook **`labs/notebooks/lab04_apis_scraping.ipynb`** from the course repository, or [open it in Google Colab](https://colab.research.google.com/github/seknewna/big-data-analytics-aims/blob/main/labs/notebooks/lab04_apis_scraping.ipynb). In class we do the core steps together; the steps below are the full lab, to finish on your own.

1. **World Bank.** Collect GDP per person (`NY.GDP.PCAP.CD`), total population (`SP.POP.TOTL`), and access to electricity (`EG.ELC.ACCS.ZS`) for the eight East African Community countries, 2000 to 2024. Handle pagination, save the raw answers in bronze, build one tidy table in silver as Parquet, and plot the three indicators for Rwanda and two neighbours.
2. **Open-Meteo.** Collect daily rainfall from 2015 to 2024 for at least six Rwandan towns, with the rate limiter and retries. Save the raw answers, build a tidy table, and compare yearly rainfall between towns. Keep this data: you can compare it with CHIRPS in Lab 10.
3. **Kinyarwanda Wikipedia.** List every article title with the `continue` token method. How many articles are there? Repeat for Swahili (`sw`) and compare. (You will analyse these Wikipedias in Lab 11.)
4. **Scraping.** Check `robots.txt`, then scrape all 1,000 books from books.toscrape.com. What is the average price for each star rating? How long did it take with a 1-second pause, and why is the pause worth it?
5. **When things go wrong.** Call `https://httpbin.org/status/503` and `https://httpbin.org/status/429` with your retrying session. Count the attempts and measure the waiting time. (httpbin is a public service for testing HTTP behaviour.)
6. **Write a data collection note** (half a page) for one source: where the data comes from, its terms of use, the rate limits you respected, whether it contains personal data, and how you stored it.

## Check yourself

1. Why should you try a bulk download or an API before scraping?
2. What is the difference between a 403 and a 429 response? What should your program do in each case?
3. You need 50,000 requests. Each takes 0.4 seconds, and the API allows 10 requests per second. How long would it take with one thread? With 20 threads?
4. A website shows people's names and phone numbers publicly. Can you scrape and store them for your project? What must you consider?

??? success "Answer to question 3"
    With one thread: \(50{,}000 \times 0.4 = 20{,}000\) seconds, about 5.6 hours. With 20 threads, the waiting alone would allow \(20{,}000 / 20 = 1{,}000\) seconds, but the rate limit allows only 10 requests per second, so the job takes at least \(50{,}000 / 10 = 5{,}000\) seconds, about 1.4 hours. Beyond about 4 threads (10 requests per second × 0.4 seconds each), adding threads does not help; it only risks 429 errors.

??? success "Answer to question 4"
    Not just because they are public. They are personal data, so Rwanda's Law No. 058/2021 still applies. You need a legal basis and a clear purpose, should collect only what you really need, must store it securely, and should check the website's terms of use and get ethics approval. Often the best answer is not to collect the personal details at all.

## Further reading

- `requests` documentation: [requests.readthedocs.io](https://requests.readthedocs.io/)
- Beautiful Soup documentation: [crummy.com/software/BeautifulSoup/bs4/doc](https://www.crummy.com/software/BeautifulSoup/bs4/doc/)
- Scrapy tutorial: [docs.scrapy.org](https://docs.scrapy.org/)
- Playwright for Python: [playwright.dev/python](https://playwright.dev/python/)
- World Bank API documentation: [datahelpdesk.worldbank.org](https://datahelpdesk.worldbank.org/knowledgebase/topics/125589)
- Open-Meteo historical weather API: [open-meteo.com/en/docs/historical-weather-api](https://open-meteo.com/en/docs/historical-weather-api)
- Mitchell, R. *Web Scraping with Python* (3rd edition). O'Reilly.
