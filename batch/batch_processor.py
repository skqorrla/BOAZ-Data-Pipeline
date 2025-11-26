import uuid
import logging
from datetime import datetime
import pandas as pd
from pymongo import MongoClient
import mysql.connector
import yaml

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def load_config():
    with open("config/config.yaml", "r") as f:
        return yaml.safe_load(f)


def get_mongodb_connection(config):
    mongo_config = config["mongodb"]
    mongo_uri = f"mongodb://{mongo_config['username']}:{mongo_config['password']}@{mongo_config['host']}:{mongo_config['port']}"
    client = MongoClient(mongo_uri)
    db = client[mongo_config["database"]]
    return client, db


def get_mysql_connection(config):
    mysql_config = config["mysql"]
    conn = mysql.connector.connect(
        host=mysql_config["host"],
        port=mysql_config["port"],
        user=mysql_config["user"],
        password=mysql_config["password"],
        database=mysql_config["database"]
    )
    return conn


def fetch_unprocessed_logs(collection):
    logger.info("MongoDB에서 미처리 로그 조회 중...")
    cursor = collection.find({"_processed": False})
    logs = list(cursor)
    logger.info(f"미처리 로그 {len(logs)}건 조회 완료")
    return logs


def transform_to_dataframe(logs):
    logger.info("로그 데이터를 DataFrame으로 변환 중...")
    
    if not logs:
        logger.info("변환할 로그가 없습니다.")
        return None
    
    df = pd.DataFrame(logs)
    
    # timestamp 변환
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df["date"] = df["timestamp"].dt.date
    df["hour"] = df["timestamp"].dt.floor("H")
    
    logger.info(f"DataFrame 변환 완료 - shape: {df.shape}")
    logger.info(f"컬럼 목록: {list(df.columns)}")
    
    return df


def insert_events(cursor, df):
    logger.info("events 테이블에 데이터 삽입 중...")
    
    insert_query = """
        INSERT INTO events (event_id, timestamp, user_id, session_id, event_type, page_url, device, browser, ip_address)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    
    count = 0
    for _, row in df.iterrows():
        values = (
            row["event_id"],
            row["timestamp"],
            row["user_id"],
            row["session_id"],
            row["event_type"],
            row["page_url"],
            row["device"],
            row["browser"],
            row["ip_address"]
        )
        cursor.execute(insert_query, values)
        count += 1
        
        if count % 100 == 0:
            logger.info(f"events 테이블 {count}건 삽입 완료...")
    
    logger.info(f"events 테이블 삽입 완료 - 총 {count}건")
    return count


def calculate_daily_user_stats(cursor, df):
    logger.info("daily_user_stats 집계 중...")
    
    stats = df.groupby(["date", "user_id"]).agg(
        page_views=("event_type", lambda x: (x == "page_view").sum()),
        clicks=("event_type", lambda x: (x == "click").sum()),
        purchases=("event_type", lambda x: (x == "purchase").sum())
    ).reset_index()
    
    # purchase 금액 계산
    purchase_df = df[df["event_type"] == "purchase"].copy()
    if not purchase_df.empty:
        purchase_df["price"] = purchase_df["metadata"].apply(lambda x: x.get("price", 0) if isinstance(x, dict) else 0)
        purchase_df["quantity"] = purchase_df["metadata"].apply(lambda x: x.get("quantity", 1) if isinstance(x, dict) else 1)
        purchase_df["total"] = purchase_df["price"] * purchase_df["quantity"]
        
        spent = purchase_df.groupby(["date", "user_id"])["total"].sum().reset_index()
        spent.columns = ["date", "user_id", "total_spent"]
        stats = stats.merge(spent, on=["date", "user_id"], how="left")
        stats["total_spent"] = stats["total_spent"].fillna(0)
    else:
        stats["total_spent"] = 0
    
    logger.info(f"daily_user_stats 집계 완료 - {len(stats)}건")
    
    upsert_query = """
        INSERT INTO daily_user_stats (stat_date, user_id, page_views, clicks, purchases, total_spent)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            page_views = page_views + VALUES(page_views),
            clicks = clicks + VALUES(clicks),
            purchases = purchases + VALUES(purchases),
            total_spent = total_spent + VALUES(total_spent)
    """
    
    count = 0
    for _, row in stats.iterrows():
        values = (
            row["date"],
            row["user_id"],
            int(row["page_views"]),
            int(row["clicks"]),
            int(row["purchases"]),
            float(row["total_spent"])
        )
        cursor.execute(upsert_query, values)
        count += 1
    
    logger.info(f"daily_user_stats 테이블 upsert 완료 - {count}건")
    return count


def calculate_hourly_page_stats(cursor, df):
    logger.info("hourly_page_stats 집계 중...")
    
    page_views = df[df["event_type"] == "page_view"]
    
    if page_views.empty:
        logger.info("page_view 이벤트가 없습니다.")
        return 0
    
    stats = page_views.groupby(["hour", "page_url"]).agg(
        view_count=("event_id", "count"),
        unique_users=("user_id", "nunique")
    ).reset_index()
    
    logger.info(f"hourly_page_stats 집계 완료 - {len(stats)}건")
    
    upsert_query = """
        INSERT INTO hourly_page_stats (stat_datetime, page_url, view_count, unique_users)
        VALUES (%s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            view_count = view_count + VALUES(view_count),
            unique_users = VALUES(unique_users)
    """
    
    count = 0
    for _, row in stats.iterrows():
        values = (
            row["hour"],
            row["page_url"],
            int(row["view_count"]),
            int(row["unique_users"])
        )
        cursor.execute(upsert_query, values)
        count += 1
    
    logger.info(f"hourly_page_stats 테이블 upsert 완료 - {count}건")
    return count


def mark_as_processed(collection, logs):
    logger.info("처리 완료된 로그 마킹 중...")
    
    ids = [log["_id"] for log in logs]
    result = collection.update_many(
        {"_id": {"$in": ids}},
        {"$set": {"_processed": True, "_processed_at": datetime.utcnow().isoformat()}}
    )
    
    logger.info(f"MongoDB 문서 {result.modified_count}건 처리 완료 마킹")
    return result.modified_count


def record_batch_status(cursor, batch_id, start_time, end_time, records_processed, status):
    query = """
        INSERT INTO batch_status (batch_id, start_time, end_time, records_processed, status)
        VALUES (%s, %s, %s, %s, %s)
    """
    cursor.execute(query, (batch_id, start_time, end_time, records_processed, status))
    logger.info(f"배치 상태 기록 완료 - batch_id={batch_id}, status={status}")


def main():
    batch_id = str(uuid.uuid4())
    start_time = datetime.now()
    
    logger.info("=" * 60)
    logger.info(f"배치 처리 시작 - batch_id={batch_id}")
    logger.info("=" * 60)
    
    config = load_config()
    
    # MongoDB 연결
    logger.info("MongoDB 연결 중...")
    mongo_client, mongo_db = get_mongodb_connection(config)
    collection = mongo_db[config["mongodb"]["collection"]]
    logger.info("MongoDB 연결 완료")
    
    # MySQL 연결
    logger.info("MySQL 연결 중...")
    mysql_conn = get_mysql_connection(config)
    mysql_cursor = mysql_conn.cursor()
    logger.info("MySQL 연결 완료")
    
    # 미처리 로그 조회
    logs = fetch_unprocessed_logs(collection)
    
    if not logs:
        logger.info("처리할 로그가 없습니다. 배치 종료.")
        end_time = datetime.now()
        record_batch_status(mysql_cursor, batch_id, start_time, end_time, 0, "completed")
        mysql_conn.commit()
        return
    
    # DataFrame 변환
    df = transform_to_dataframe(logs)
    
    # MySQL 적재
    logger.info("-" * 40)
    logger.info("MySQL 적재 시작")
    logger.info("-" * 40)
    
    events_count = insert_events(mysql_cursor, df)
    daily_stats_count = calculate_daily_user_stats(mysql_cursor, df)
    hourly_stats_count = calculate_hourly_page_stats(mysql_cursor, df)
    
    # MongoDB 처리 완료 마킹
    mark_as_processed(collection, logs)
    
    # 배치 상태 기록
    end_time = datetime.now()
    record_batch_status(mysql_cursor, batch_id, start_time, end_time, len(logs), "completed")
    
    # 커밋
    mysql_conn.commit()
    logger.info("MySQL 트랜잭션 커밋 완료")
    
    # 연결 종료
    mysql_cursor.close()
    mysql_conn.close()
    mongo_client.close()
    
    duration = (end_time - start_time).total_seconds()
    
    logger.info("=" * 60)
    logger.info("배치 처리 완료")
    logger.info(f"  - batch_id: {batch_id}")
    logger.info(f"  - 처리 건수: {len(logs)}")
    logger.info(f"  - events 삽입: {events_count}")
    logger.info(f"  - daily_user_stats upsert: {daily_stats_count}")
    logger.info(f"  - hourly_page_stats upsert: {hourly_stats_count}")
    logger.info(f"  - 소요 시간: {duration:.2f}초")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()

