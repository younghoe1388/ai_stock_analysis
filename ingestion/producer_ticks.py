"""模拟港股实时行情，写入 Kafka topic: market-tick"""
import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

SYMBOLS_BASE = {
    "0700.HK": 420.0,   
    "0005.HK": 75.0,    
    "9988.HK": 95.0,    
    "1299.HK": 65.0,    
    "3690.HK": 120.0,   
}


def get_base_prices() -> dict[str, float]:
    """尝试从 yfinance 拿最新收盘价；拿不到就用默认价，保证脚本能跑。"""
    try:
        import yfinance as yf
        prices = {}
        for sym in SYMBOLS_BASE:
            hist = yf.Ticker(sym).history(period="1d")
            if not hist.empty:
                close_price = hist["Close"]
                latest = close_price.iloc[-1]
                prices[sym] = round(float(latest), 2)
            print("Get prices:", prices)
        return prices
    except Exception as e:
        print("yfinance is invalid, use default prices:", e)
    return SYMBOLS_BASE.copy()


def main():
    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    prices = get_base_prices()
    print("Starting producing with prices, press Ctrl+C to stop:", prices)
    while True:
        for sym in prices:
            # 随机游走模拟价格波动
            prices[sym] = round(prices[sym] * (1 + random.gauss(0, 0.003)), 2)
            tick = {
                "symbol": sym,
                "price": prices[sym],
                "volume": random.randint(100, 50000),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
            producer.send("market-tick", tick)
            print(tick)
        producer.flush()
        time.sleep(2)


if __name__ == "__main__":
    main()
