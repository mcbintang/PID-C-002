"""Exercise the default dashboard while the latest daily fact still belongs to yesterday."""
from datetime import datetime, time, timedelta, timezone
from uuid import uuid4

from scripts.verify_e2e import _connect
from src.dashboard import create_app
from src.streaming_rules import WIB, time_key_and_dim_row


def main():
    conn = _connect()
    marker = str(uuid4())
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT MAX(date_wib) FROM fact_machine_daily")
            last_day = cur.fetchone()[0]
            midnight = datetime.combine(last_day + timedelta(days=1), time(0, 1), WIB)
            event = midnight.astimezone(timezone.utc).replace(tzinfo=None)
            dim = time_key_and_dim_row(midnight)
            cur.execute("INSERT IGNORE INTO dim_time VALUES (%s,%s,%s,%s,%s,%s,%s)", dim)
            cur.execute("""INSERT INTO fact_alert
                (time_key,event_time,detected_at,date_wib,machine_id,failure_code,episode_key,source,detail)
                VALUES (%s,%s,%s,%s,'PUMP-02','DRY_RUN',%s,'stream',%s)""",
                (dim[0], event, event, midnight.date(), marker, marker))
        conn.commit()
        client = create_app().test_client()
        data = client.get("/api/overview?days=7").get_json()
        assert any(a["detail"] == marker for a in data["alerts"]), "00:01 live alert hidden"
        assert max(row["date_wib"] for row in data["daily"]) == str(last_day)
        assert marker in client.get("/?days=7").get_data(as_text=True)
        print("PASS midnight alert visible before daily ETL")
    finally:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM fact_alert WHERE episode_key=%s", (marker,))
        conn.commit()
        conn.close()


if __name__ == "__main__":
    main()

