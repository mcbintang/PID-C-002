"""Konfigurasi koneksi layanan dari variabel lingkungan tanpa kredensial hardcode."""
import os


def mysql_config() -> dict:
    password = os.getenv("MYSQL_PASSWORD", "")
    user = os.getenv("MYSQL_USER", "pid2b_user")
    return {
        "host": os.getenv("MYSQL_HOST", "mysql"),
        "port": int(os.getenv("MYSQL_PORT", "3306")),
        "user": user,
        "password": password,
        "database": os.getenv("MYSQL_DB") or os.getenv("MYSQL_DATABASE", "pid2b_dw"),
    }


def mongo_config() -> dict:
    return {
        "uri": os.getenv("MONGO_URI", "mongodb://mongodb:27017"),
        "db": os.getenv("MONGO_DB", "pid2b_raw"),
        "collection": os.getenv("MONGO_COLL", "telemetry"),
    }


def kafka_config() -> dict:
    return {
        "bootstrap": os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
        "topic": os.getenv("KAFKA_TOPIC", "pump.telemetry.raw"),
    }
