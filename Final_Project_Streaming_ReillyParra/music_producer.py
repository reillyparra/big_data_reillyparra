"""
Music Streaming Producer - Final Project (Part II) - Big Data Engineering, ITESO
Author: Reilly Parra Barroso

Simulates a music streaming service: users play, skip and like songs.
Each event is sent as a JSON message to a Kafka topic, using the user_id as key.

Usage (inside the Spark-Notebook container):
    python3 music_producer.py --broker kafka:9093 --topic music-events --rate 2
    python3 music_producer.py --broker kafka:9093 --topic music-events --records 200
    python3 music_producer.py --dry-run --records 5      # prints messages, no Kafka
"""

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta

# ---------------------------------------------------------------------------
# Catalog: artists -> albums -> songs (durations are approximate, in seconds)
# ---------------------------------------------------------------------------
CATALOG = [
    {
        "artist_id": "A01", "artist_name": "Tame Impala", "genre": "Psychedelic Pop",
        "albums": [
            {"album_id": "AL01", "title": "Currents", "year": 2015, "songs": [
                ("Let It Happen", 467), ("Nangs", 107), ("The Moment", 255),
                ("Yes I'm Changing", 270), ("Eventually", 319), ("Gossip", 55),
                ("The Less I Know the Better", 216), ("Past Life", 227),
                ("Disciples", 108), ("'Cause I'm a Man", 241),
                ("Reality in Motion", 252), ("Love/Paranoia", 185),
                ("New Person, Same Old Mistakes", 363),
            ]},
            {"album_id": "AL02", "title": "The Slow Rush", "year": 2020, "songs": [
                ("One More Year", 324), ("Instant Destiny", 193), ("Borderline", 277),
                ("Posthumous Forgiveness", 366), ("Breathe Deeper", 372),
                ("Tomorrow's Dust", 297), ("On Track", 299), ("Lost in Yesterday", 249),
                ("Is It True", 239), ("It Might Be Time", 273), ("Glimmer", 128),
                ("One More Hour", 432),
            ]},
        ],
    },
    {
        "artist_id": "A02", "artist_name": "Fleetwood Mac", "genre": "Soft Rock",
        "albums": [
            {"album_id": "AL03", "title": "Tango in the Night", "year": 1987, "songs": [
                ("Isn't It Midnight", 246),
            ]},
        ],
    },
    {
        "artist_id": "A03", "artist_name": "Cocteau Twins", "genre": "Dream Pop",
        "albums": [
            {"album_id": "AL04", "title": "Heaven or Las Vegas", "year": 1990, "songs": [
                ("Cherry-Coloured Funk", 192), ("Pitch the Baby", 196),
                ("Iceblink Luck", 198), ("Fifty-Fifty Clown", 190),
                ("Heaven or Las Vegas", 297), ("Fotzepolitic", 210),
            ]},
            {"album_id": "AL05", "title": "Treasure", "year": 1984, "songs": [
                ("Lorelei", 223), ("Persephone", 254),
            ]},
            {"album_id": "AL06", "title": "Head over Heels", "year": 1983, "songs": [
                ("Sugar Hiccup", 230),
            ]},
            {"album_id": "AL07", "title": "Blue Bell Knoll", "year": 1988, "songs": [
                ("Carolyn's Fingers", 188),
            ]},
        ],
    },
    {
        "artist_id": "A04", "artist_name": "Yann Tiersen", "genre": "Neoclassical",
        "albums": [
            {"album_id": "AL08", "title": "Le Fabuleux Destin d'Amélie Poulain", "year": 2001, "songs": [
                ("Comptine d'un autre été, l'après-midi", 140),
                ("La Valse d'Amélie", 160), ("J'y suis jamais allé", 95),
                ("Le Moulin", 268), ("La Dispute", 165), ("Rue des Cascades", 210),
            ]},
            {"album_id": "AL09", "title": "EUSA", "year": 2016, "songs": [
                ("Porz Goret", 300),
            ]},
        ],
    },
]


def build_songs():
    """Flatten the catalog into a list of song dicts with a stable song_id."""
    songs, n = [], 1
    for artist in CATALOG:
        for album in artist["albums"]:
            for title, duration in album["songs"]:
                songs.append({
                    "song_id": f"S{n:03d}",
                    "song_title": title,
                    "duration_sec": duration,
                    "album_id": album["album_id"],
                    "album_title": album["title"],
                    "album_year": album["year"],
                    "artist_id": artist["artist_id"],
                    "artist_name": artist["artist_name"],
                    "genre": artist["genre"],
                })
                n += 1
    return songs


SONGS = build_songs()
GENRES = sorted({s["genre"] for s in SONGS})

# ---------------------------------------------------------------------------
# Users (fictional). Each user has favourite genres -> more plays/likes there
# ---------------------------------------------------------------------------
FIRST_NAMES = ["Reilly", "Denisse", "Mariana", "Diego", "Michel", "Augusto", "Bruno", "Alejandra",
               "Regina", "Santiago", "Ximena", "Andrés", "Renata", "Alberto", "Ramon",
               "Sergio", "Daniela", "Julián", "Lucía", "Tomás", "Paula", "Andrea",
               "Elena", "Gael", "Natalia"]
COUNTRIES = ["MX", "MX", "MX", "US", "AR", "CO", "CL", "ES", "FR"]
DEVICES = ["mobile", "mobile", "desktop", "web", "smart_speaker"]

random.seed(42)  # same users on every run (events stay random below)
USERS = []
for i, name in enumerate(FIRST_NAMES, start=1):
    USERS.append({
        "user_id": f"U{i:03d}",
        "user_name": name,
        "country": random.choice(COUNTRIES),
        "plan": random.choices(["free", "premium"], weights=[0.4, 0.6])[0],
        "favorite_genres": random.sample(GENRES, k=2),
    })
random.seed()  # back to a random seed for the events


def pick_song(user):
    """70% of the time pick a song from the user's favourite genres."""
    if random.random() < 0.7:
        pool = [s for s in SONGS if s["genre"] in user["favorite_genres"]]
    else:
        pool = SONGS
    return random.choice(pool)


def pick_action(user, song):
    """play / skip / like, biased by the user's taste."""
    if song["genre"] in user["favorite_genres"]:
        weights = [0.65, 0.12, 0.23]
    else:
        weights = [0.55, 0.38, 0.07]
    return random.choices(["play", "skip", "like"], weights=weights)[0]


def generate_event(late_ratio=0.05):
    user = random.choice(USERS)
    song = pick_song(user)
    action = pick_action(user, song)
    duration = song["duration_sec"]

    if action == "skip":
        seconds_played = random.randint(3, 29)                  # skipped early
    elif action == "like":
        seconds_played = random.randint(int(duration * 0.5), duration)
    else:  # play
        seconds_played = random.randint(int(duration * 0.6), duration)

    # Event time = now. A small fraction arrives late (1-4 min) to test watermarks
    event_time = datetime.now()
    if random.random() < late_ratio:
        event_time -= timedelta(seconds=random.randint(60, 240))

    return {
        "event_id": str(uuid.uuid4()),
        "event_time": event_time.strftime("%Y-%m-%d %H:%M:%S"),
        "user_id": user["user_id"],
        "user_name": user["user_name"],
        "country": user["country"],
        "plan": user["plan"],
        "song_id": song["song_id"],
        "song_title": song["song_title"],
        "duration_sec": duration,
        "album_id": song["album_id"],
        "album_title": song["album_title"],
        "album_year": song["album_year"],
        "artist_id": song["artist_id"],
        "artist_name": song["artist_name"],
        "genre": song["genre"],
        "action": action,
        "seconds_played": seconds_played,
        "device": random.choice(DEVICES),
    }


def parse_args():
    p = argparse.ArgumentParser(description="Music streaming Kafka producer")
    p.add_argument("--broker", default="kafka:9093", help="Kafka bootstrap server")
    p.add_argument("--topic", default="music-events", help="Kafka topic")
    p.add_argument("--rate", type=float, default=2.0, help="Events per second (average)")
    p.add_argument("--records", type=int, default=0, help="Number of events (0 = infinite)")
    p.add_argument("--late-ratio", type=float, default=0.05, help="Fraction of late events")
    p.add_argument("--dry-run", action="store_true", help="Print events, don't send to Kafka")
    return p.parse_args()


def main():
    args = parse_args()

    producer = None
    if not args.dry_run:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=args.broker,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            acks="all",
            linger_ms=10,
        )
        print(f"Connected to {args.broker} -> topic '{args.topic}' "
              f"({len(SONGS)} songs, {len(USERS)} users, ~{args.rate} events/s)")

    sent = 0
    try:
        while args.records == 0 or sent < args.records:
            event = generate_event(args.late_ratio)
            if producer:
                producer.send(args.topic, key=event["user_id"], value=event)
            sent += 1
            print(f"[{sent}] {event['event_time']} | {event['user_id']} {event['action']:<4} | "
                  f"{event['artist_name']} - {event['song_title']} ({event['seconds_played']}s)")
            # random delay around the requested rate (exponential => realistic bursts)
            time.sleep(random.expovariate(args.rate) if not args.dry_run else 0)
    except KeyboardInterrupt:
        print("\nStopped by user (Ctrl+C)")
    finally:
        if producer:
            producer.flush()
            producer.close()
        print(f"Total events sent: {sent}")


if __name__ == "__main__":
    main()
