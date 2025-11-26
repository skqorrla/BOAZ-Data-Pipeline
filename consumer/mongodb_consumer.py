import json
import logging
from datetime import datetime
from kafka import KafkaConsumer
from pymongo import MongoClient
import yaml

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def load_config():
    with open("config/config.yaml", "r") as f:
        return yaml.safe_load(f)


def main():
    config = load_config()
    
    # Kafka 설정
    kafka_config = config["kafka"]
    bootstrap_servers = kafka_config["bootstrap_servers"]
    topic = kafka_config["topic"]
    group_id = kafka_config["group_id"]
    
    # MongoDB 설정
    mongo_config = config["mongodb"]
    mongo_uri = f"mongodb://{mongo_config['username']}:{mongo_config['password']}@{mongo_config['host']}:{mongo_config['port']}"
    
    logger.info(f"MongoDB 연결 중... host={mongo_config['host']}:{mongo_config['port']}")
    client = MongoClient(mongo_uri)
    db = client[mongo_config["database"]]
    collection = db[mongo_config["collection"]]
    logger.info(f"MongoDB 연결 완료. database={mongo_config['database']}, collection={mongo_config['collection']}")
    
    logger.info(f"Kafka Consumer 초기화 중... bootstrap_servers={bootstrap_servers}, topic={topic}")
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='earliest',
        api_version=(2, 5, 0)
    )
    logger.info("Kafka Consumer 연결 완료. 메시지 수신 대기 중...")
    
    count = 0
    for message in consumer:
        log_data = message.value
        log_data["_kafka_offset"] = message.offset
        log_data["_kafka_partition"] = message.partition
        log_data["_ingested_at"] = datetime.utcnow().isoformat()
        log_data["_processed"] = False
        
        result = collection.insert_one(log_data)
        count += 1
        
        logger.info(
            f"[{count}] MongoDB 저장 완료 - "
            f"offset={message.offset}, "
            f"user={log_data['user_id']}, "
            f"event={log_data['event_type']}, "
            f"mongo_id={result.inserted_id}"
        )


if __name__ == "__main__":
    main()

