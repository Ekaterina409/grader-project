import logging
import os
import requests
import psycopg2
from psycopg2.extras import execute_values
from datetime import datetime
import ast
import csv
import smtplib
import ssl
from email.message import EmailMessage
from dotenv import load_dotenv

load_dotenv()

EMAIL_SENDER = os.getenv("EMAIL_SENDER")
EMAIL_PASSWORD = os.getenv("EMAIL_PASSWORD")
EMAIL_RECIPIENT = os.getenv("EMAIL_RECIPIENT", EMAIL_SENDER)
SMTP_SERVER = os.getenv("SMTP_SERVER", "smtp.mail.ru")
SMTP_PORT = int(os.getenv("SMTP_PORT", 465))

def setup_logger():
    logs_dir = "logs"
    os.makedirs(logs_dir, exist_ok=True)
    today = datetime.now()
    for filename in os.listdir(logs_dir):
        if filename.startswith("log_") and filename.endswith(".txt"):
            try:
                file_date = datetime.strptime(filename[4:-4], "%Y-%m-%d")
                if (today - file_date).days > 3:
                    os.remove(os.path.join(logs_dir, filename))
            except ValueError:
                continue
    log_file = os.path.join(logs_dir, f"log_{today.strftime('%Y-%m-%d')}.txt")
    logger = logging.getLogger("GraderParser")
    logger.setLevel(logging.INFO)
    if logger.handlers:
        logger.handlers.clear()
    formatter = logging.Formatter('%(asctime)s | %(levelname)s | %(message)s')
    fh = logging.FileHandler(log_file, encoding='utf-8')
    fh.setFormatter(formatter)
    logger.addHandler(fh)
    sh = logging.StreamHandler()
    sh.setFormatter(formatter)
    logger.addHandler(sh)
    return logger

def fetch_grader_data(start: str, end: str, logger) -> list:
    url = "https://b2b.itresume.ru/api/statistics"
    params = {"client": "Skillfactory", "client_key": "M2MGWS", "start": start, "end": end}
    logger.info(f"Fetch: {start} -> {end}")
    try:
        response = requests.get(url, params=params, timeout=60)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Got records: {len(data)}")
        return data
    except Exception as e:
        logger.error(f"API Error: {e}")
        return []

def parse_passback_params(passback_str: str, logger) -> dict:
    try:
        if not passback_str or passback_str == "None":
            return {}
        parsed = ast.literal_eval(passback_str)
        return {"oauth_consumer_key": parsed.get("oauth_consumer_key"), "lis_result_sourcedid": parsed.get("lis_result_sourcedid"), "lis_outcome_service_url": parsed.get("lis_outcome_service_url")} if isinstance(parsed, dict) else {}
    except:
        return {}

def prepare_record(raw: dict, logger) -> dict | None:
    try:
        user_id = raw.get("lti_user_id")
        if not user_id:
            logger.warning("Skip: no lti_user_id")
            return None
        attempt_type = raw.get("attempt_type")
        if attempt_type not in ("run", "submit"):
            return None
        try:
            created_at = datetime.strptime(raw["created_at"], "%Y-%m-%d %H:%M:%S.%f")
        except:
            try:
                created_at = datetime.strptime(raw["created_at"], "%Y-%m-%d %H:%M:%S")
            except:
                created_at = None
        parsed = parse_passback_params(raw.get("passback_params", ""), logger)
        return {"user_id": user_id, "oauth_consumer_key": parsed.get("oauth_consumer_key"), "lis_result_sourcedid": parsed.get("lis_result_sourcedid"), "lis_outcome_service_url": parsed.get("lis_outcome_service_url"), "is_correct": raw.get("is_correct"), "attempt_type": attempt_type, "created_at": created_at}
    except Exception as e:
        logger.error(f"Error: {e}")
        return None

def load_to_db(records: list, logger):
    if not records:
        return
    try:
        conn = psycopg2.connect(host="localhost", port=5432, database="cool_analyst", user="postgres", password="postgres123")
        cur = conn.cursor()
        logger.info(f"Loading {len(records)} records...")
        values = [(r["user_id"], r["oauth_consumer_key"], r["lis_result_sourcedid"], r["lis_outcome_service_url"], r["is_correct"], r["attempt_type"], r["created_at"]) for r in records]
        execute_values(cur, "INSERT INTO student_attempts (user_id, oauth_consumer_key, lis_result_sourcedid, lis_outcome_service_url, is_correct, attempt_type, created_at) VALUES %s", values)
        conn.commit()
        logger.info(f"Loaded: {len(records)}")
        cur.close()
        conn.close()
    except Exception as e:
        logger.error(f"DB Error: {e}")

def aggregate_and_export_stats(logger):
    logger.info("Aggregating...")
    try:
        conn = psycopg2.connect(host="localhost", port=5432, database="cool_analyst", user="postgres", password="postgres123")
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*), COUNT(DISTINCT user_id), SUM(CASE WHEN LOWER(is_correct) IN ('true', '1', 'yes') THEN 1 ELSE 0 END), SUM(CASE WHEN attempt_type = 'submit' THEN 1 ELSE 0 END), SUM(CASE WHEN attempt_type = 'run' THEN 1 ELSE 0 END), COUNT(DISTINCT lis_result_sourcedid) FROM student_attempts")
        row = cur.fetchone()
        total = row[0] or 0
        success = row[2] or 0
        rate = round((success / total * 100), 2) if total > 0 else 0
        stats = {'report_date': datetime.now().strftime('%Y-%m-%d'), 'total_attempts': total, 'unique_users': row[1] or 0, 'successful_attempts': success, 'success_rate_pct': rate, 'submit_attempts': row[3] or 0, 'run_attempts': row[4] or 0, 'unique_tasks': row[5] or 0}
        csv_file = f"grader_stats_{stats['report_date']}.csv"
        with open(csv_file, 'w', encoding='utf-8-sig', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=stats.keys(), delimiter=';')
            writer.writeheader()
            stats_csv = stats.copy()
            stats_csv['success_rate_pct'] = f"{rate}".replace('.', ',')
            writer.writerow(stats_csv)
        logger.info(f"Saved to {csv_file}")
        cur.close()
        conn.close()
        return stats
    except Exception as e:
        logger.error(f"Agg Error: {e}")
        return None

def send_email_notification(stats: dict, logger):
    if not stats or not all([EMAIL_SENDER, EMAIL_PASSWORD]):
        logger.warning("No email settings found!")
        return
    try:
        logger.info("Sending email...")
        msg = EmailMessage()
        msg['Subject'] = f"Report: {stats['report_date']}"
        msg['From'] = EMAIL_SENDER
        msg['To'] = EMAIL_RECIPIENT
        body = f"Report: {stats['report_date']}\nTotal: {stats['total_attempts']}\nUsers: {stats['unique_users']}\nSuccess: {stats['successful_attempts']}\nRate: {stats['success_rate_pct']}%\nSubmit: {stats['submit_attempts']}\nRun: {stats['run_attempts']}\nTasks: {stats['unique_tasks']}"
        msg.set_content(body)
        context = ssl.create_default_context()
        with smtplib.SMTP_SSL(SMTP_SERVER, SMTP_PORT, context=context) as server:
            server.login(EMAIL_SENDER, EMAIL_PASSWORD)
            server.send_message(msg)
        logger.info("Email sent!")
    except smtplib.SMTPAuthenticationError:
        logger.error("Auth Error: check password")
    except Exception as e:
        logger.error(f"Send Error: {e}")

def main():
    logger = setup_logger()
    logger.info("=" * 60)
    logger.info("Start Script")
    logger.info("=" * 60)
    raw_data = fetch_grader_data("2023-05-30 00:00:00.000000", "2023-05-31 23:59:59.999999", logger)
    if not raw_data:
        logger.warning("No API data")
        return
    logger.info("Processing...")
    valid_records = [rec for item in raw_data if (rec := prepare_record(item, logger))]
    logger.info(f"Valid: {len(valid_records)}")
    load_to_db(valid_records, logger)
    stats = aggregate_and_export_stats(logger)
    if stats:
        send_email_notification(stats, logger)
    logger.info("=" * 60)
    logger.info("Finished")
    logger.info("=" * 60)

if __name__ == "__main__":
    main()