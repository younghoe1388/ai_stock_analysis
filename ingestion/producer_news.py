import json
import re                                   # 可选：清掉摘要里的 HTML 标签
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime 

import feedparser
import requests
from kafka import KafkaProducer
"""关键词映射：{"腾讯": "0700.HK", "0700": "0700.HK", "汇丰": "0005.HK", ...}"""
def fetch_feed(url: str, source: str) -> list[dict]:
    """抓取 RSS feed，返回新闻列表，每条新闻是 dict，包含 symbol、title、summary、link、published。"""
    response = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout = 10)
    response.raise_for_status()

    feed = feedparser.parse(response.content)
    news_list = []
    for entry in feed.entries:
        title = entry.get("title", "").strip()
        link = entry.get("link", "")
        summary = entry.get("summary", "") or entry.get("description", "")
        published = entry.get("published", "") or entry.get("updated", "")

        # 标题或链接空的跳过
        if not title or not link:
            continue

        summarise = {
            "title": title,
            "summary": summary[:500],  # 截断摘要，避免过长
            "link": link,
            "published": published,
            "source": source,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
        news_list.append(summarise)
    return news_list

KEYWORDS = {
    "腾讯": "0700.HK", "0700": "0700.HK", "tencent": "0700.HK",
    "汇丰": "0005.HK", "0005": "0005.HK", "hsbc": "0005.HK",
    "阿里": "9988.HK", "9988": "9988.HK", "alibaba": "9988.HK",
    "友邦": "1299.HK", "1299": "1299.HK", "aia": "1299.HK",
    "美团": "3690.HK", "3690": "3690.HK", "meituan": "3690.HK",
}
def filter_news(news_list: list[dict]) -> list[dict]:
    filtered_news = []
    for news in news_list:
        text = (news["title"] + " " + news["summary"]).lower()
        matched_symbols = set()

        for keyword, symbol in KEYWORDS.items():
            if keyword.lower() in text:
                matched_symbols.add(symbol)

        if matched_symbols:
            news["symbols"] = list(matched_symbols)
            filtered_news.append(news)
    return filtered_news

def main():
    producer = KafkaProducer(
        bootstrap_servers = "localhost:9092",
        value_serializer = lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8")
    )
    seen = set()  # 用于去重，存储已发送的新闻链接
    FEEDS = [
        ("https://news.google.com/rss/search?q=港股+OR+恒生指数+OR+腾讯+OR+汇丰+OR+阿里巴巴+OR+美团+OR+友邦&hl=zh-CN&gl=CN&ceid=CN:zh-Hans", "google-news"),
        ("https://www.scmp.com/rss/92/feed", "scmp"),
        ("https://feeds.finance.yahoo.com/rss/2.0/headline?s=0700.HK&region=US&lang=en-US", "yahoo-finance"),
    ]
    while True:
        for link, source in FEEDS:
            try:
                news_list = fetch_feed(link, source=source)
            except Exception as e:
                print(f"Error occurred while fetching feed {link}: {e}")
                continue
            filtered_news = filter_news(news_list)
            for news in filtered_news:
                try:
                    if news["link"] not in seen:
                        producer.send("market-news", news)
                        seen.add(news["link"])
                        print(news)
                except Exception as e:
                    print(f"Error occurred while processing news: {e}")
                    continue
        producer.flush()
        time.sleep(60)  # 每分钟抓取一次新闻链接

if __name__ == "__main__":
    main()

