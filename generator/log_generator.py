import json
import random
import time
import uuid
import logging
from datetime import datetime
from kafka import KafkaProducer
import yaml

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# 샘플 데이터
USERS = [f"user_{i:04d}" for i in range(1, 101)]
PAGES = [
    "/", "/products", "/products/1", "/products/2", "/products/3",
    "/cart", "/checkout", "/about", "/contact", "/search"
]
EVENT_TYPES = ["page_view", "click", "scroll", "purchase", "add_to_cart", "search"]
DEVICES = ["desktop", "mobile", "tablet"]
BROWSERS = ["Chrome", "Safari", "Firefox", "Edge"]


def load_config():
    with open("config/config.yaml", "r") as f:
        return yaml.safe_load(f)


def generate_log():
    user_id = random.choice(USERS)
    event_type = random.choice(EVENT_TYPES)
    
    log = {
        "event_id": str(uuid.uuid4()),
        "timestamp": datetime.utcnow().isoformat(),
        "user_id": user_id,
        "session_id": f"sess_{user_id}_{random.randint(1, 5)}",
        "event_type": event_type,
        "page_url": random.choice(PAGES),
        "device": random.choice(DEVICES),
        "browser": random.choice(BROWSERS),
        "ip_address": f"192.168.{random.randint(1, 255)}.{random.randint(1, 255)}",
        "metadata": {}
    }
    
    if event_type == "purchase":
        log["metadata"] = {
            "product_id": random.randint(1, 100),
            "price": random.randint(1000, 100000),
            "quantity": random.randint(1, 3)
        }
    elif event_type == "search":
        log["metadata"] = {
            "query": random.choice(["laptop", "phone", "tablet", "headphones", "keyboard"])
        }
    
    return log


def main():
    config = load_config()
    
    bootstrap_servers = config["kafka"]["bootstrap_servers"]
    topic = config["kafka"]["topic"]
    interval = config["generator"]["interval_seconds"]
    
    logger.info(f"Kafka Producer 초기화 중... bootstrap_servers={bootstrap_servers}")
    
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        api_version=(2, 5, 0)
    )
    
    logger.info(f"Kafka Producer 연결 완료. topic={topic}, interval={interval}s")
    logger.info("로그 생성 시작...")
    
    count = 0
    while True:
        log = generate_log()
        producer.send(topic, value=log)
        count += 1
        
        logger.info(f"[{count}] 로그 전송 - user={log['user_id']}, event={log['event_type']}, page={log['page_url']}")
        
        time.sleep(interval)


if __name__ == "__main__":
    main()

