import hashlib
import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer

LOGGER = logging.getLogger("opensky_collector")

STATE_FIELDS = [
    "icao24",
    "callsign",
    "origin_country",
    "time_position",
    "last_contact",
    "longitude",
    "latitude",
    "baro_altitude",
    "on_ground",
    "velocity",
    "true_track",
    "vertical_rate",
    "sensors",
    "geo_altitude",
    "squawk",
    "spi",
    "position_source",
    "category",
]


def load_dotenv(path=".env"):
    if not os.path.exists(path):
        return
    with open(path, "r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key, value)


def epoch_to_iso(value):
    if value is None:
        return None
    return datetime.fromtimestamp(float(value), timezone.utc).isoformat().replace("+00:00", "Z")


def clean_callsign(value):
    if value is None:
        return None
    stripped = str(value).strip()
    return stripped or None


def deterministic_event_id(state):
    parts = [
        state.get("icao24"),
        state.get("last_contact"),
        state.get("latitude"),
        state.get("longitude"),
        state.get("baro_altitude"),
    ]
    raw = "|".join("" if value is None else str(value) for value in parts)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def row_to_state(row):
    return dict(zip(STATE_FIELDS, row))


def normalize_state(row, observed_at, api_request_id):
    state = row_to_state(row)
    icao24 = state.get("icao24")
    if not icao24:
        return None

    event_time = epoch_to_iso(state.get("time_position"))
    if event_time is None:
        event_time = epoch_to_iso(state.get("last_contact"))
    if event_time is None:
        return None

    return {
        "event_id": deterministic_event_id(state),
        "api_request_id": api_request_id,
        "icao24": str(icao24).lower(),
        "callsign": clean_callsign(state.get("callsign")),
        "origin_country": state.get("origin_country"),
        "event_time": event_time,
        "last_contact": epoch_to_iso(state.get("last_contact")),
        "observed_at": observed_at.isoformat().replace("+00:00", "Z"),
        "latitude": state.get("latitude"),
        "longitude": state.get("longitude"),
        "baro_altitude_m": state.get("baro_altitude"),
        "geo_altitude_m": state.get("geo_altitude"),
        "velocity_mps": state.get("velocity"),
        "true_track": state.get("true_track"),
        "vertical_rate_mps": state.get("vertical_rate"),
        "on_ground": state.get("on_ground"),
        "squawk": state.get("squawk"),
        "position_source": state.get("position_source"),
        "category": state.get("category"),
        "source": "opensky",
    }


class OpenSkyClient:
    def __init__(self):
        self.client_id = os.getenv("OPENSKY_CLIENT_ID")
        self.client_secret = os.getenv("OPENSKY_CLIENT_SECRET")
        self.token_url = os.getenv("OPENSKY_TOKEN_URL")
        self.states_url = os.getenv("OPENSKY_STATES_URL", "https://opensky-network.org/api/states/all")
        self.access_token = None
        self.token_expires_at = 0.0

    def get_token(self):
        if self.access_token and time.time() < self.token_expires_at - 60:
            return self.access_token

        if not self.client_id or not self.client_secret or not self.token_url:
            raise RuntimeError("OpenSky OAuth settings are missing. Fill OPENSKY_CLIENT_ID and OPENSKY_CLIENT_SECRET.")

        response = requests.post(
            self.token_url,
            data={"grant_type": "client_credentials"},
            auth=(self.client_id, self.client_secret),
            timeout=20,
        )
        response.raise_for_status()
        payload = response.json()
        self.access_token = payload["access_token"]
        self.token_expires_at = time.time() + int(payload.get("expires_in", 1800))
        return self.access_token

    def fetch_states(self):
        params = {
            "lamin": os.getenv("REGION_MIN_LAT", "18.40"),
            "lamax": os.getenv("REGION_MAX_LAT", "19.60"),
            "lomin": os.getenv("REGION_MIN_LON", "72.60"),
            "lomax": os.getenv("REGION_MAX_LON", "73.95"),
        }
        headers = {"Authorization": f"Bearer {self.get_token()}"}
        response = requests.get(self.states_url, params=params, headers=headers, timeout=30)
        if response.status_code == 429:
            retry_after = response.headers.get("retry-after-seconds")
            retry_after = retry_after or response.headers.get("Retry-After") or "60"
            raise RateLimited(int(retry_after))
        response.raise_for_status()
        return response.json().get("states") or []


class RateLimited(Exception):
    def __init__(self, retry_after_seconds):
        super().__init__(f"OpenSky rate limited; retry after {retry_after_seconds} seconds")
        self.retry_after_seconds = retry_after_seconds


def delivery_report(error, message):
    if error:
        LOGGER.error("Kafka delivery failed: %s", error)
    else:
        LOGGER.debug("Published event to %s[%s] offset %s", message.topic(), message.partition(), message.offset())


def publish_events(producer, topic, rows, observed_at, api_request_id):
    published = 0
    for row in rows:
        event = normalize_state(row, observed_at, api_request_id)
        if event is None:
            continue

        producer.produce(
            topic,
            key=event["icao24"],
            value=json.dumps(event, separators=(",", ":")),
            callback=delivery_report,
        )
        producer.poll(0)
        published += 1

    producer.flush(10)
    return published


def run():
    load_dotenv()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
    producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")})
    topic = os.getenv("KAFKA_STATE_TOPIC", "aircraft-state-events")
    poll_interval = int(os.getenv("POLL_INTERVAL_SECONDS", "10"))
    client = OpenSkyClient()
    backoff = poll_interval
    LOGGER.info("Starting OpenSky collector with poll interval %s seconds", poll_interval)

    while True:
        api_request_id = str(uuid.uuid4())
        observed_at = datetime.now(timezone.utc)
        try:
            rows = client.fetch_states()
            published = publish_events(producer, topic, rows, observed_at, api_request_id)
            LOGGER.info("Published %s aircraft observations for request %s", published, api_request_id)
            backoff = poll_interval
            time.sleep(poll_interval)
        except RateLimited as exc:
            LOGGER.warning("%s", exc)
            time.sleep(exc.retry_after_seconds)
        except Exception:
            LOGGER.exception("Collector cycle failed")
            time.sleep(backoff)
            backoff = min(backoff * 2, 300)


if __name__ == "__main__":
    run()
