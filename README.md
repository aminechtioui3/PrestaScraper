# PrestaShop Product Scraper (URL-only)

Scrapes product pages from a PrestaShop website.
Strategy:
- sitemap discovery (fast)
- fallback listing crawl (best-sales/promotions/new-products pages)

## Install
pip install -r requirements.txt

## Run
python prestashop_scraper.py exemplepresta.com
products.jsonl --max 200

## Notes
Use only on sites you own or have permission to scrape. Respect robots.txt and Terms of Service.