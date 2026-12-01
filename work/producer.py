"""
producer.py - Generateur de commandes FastFood.ma

Modes :
  python producer.py --mode restaurants                  -> cree data/restaurants.json (200 lignes)
  python producer.py --mode file --n 50000               -> cree data/orders_history.jsonl
  python producer.py --mode kafka --rate 20              -> publie en continu dans le topic Kafka "orders"

Chaque evenement = un changement d'etat d'une commande :
  CREATED -> PICKED_UP -> DELIVERED   (ou CANCELLED)
Cas reels simules : ~5 % d'evenements en retard (jusqu'a 15 min) et ~2 % de doublons.
"""
import argparse
import json
import os
import random
import time
from datetime import datetime, timedelta, timezone

SEED = 42
N_RESTAURANTS = 200
N_CUSTOMERS = 20000
COURIERS_PER_CITY = 25
LATE_RATE = 0.05          # ~5 % d'evenements en retard
DUP_RATE = 0.02           # ~2 % de doublons (meme order_id + meme status)
MAX_LATE_MIN = 15

CITIES = {
    # ville: (code livreur, poids, latitude, longitude)
    "Casablanca": ("CAS", 0.40, 33.5731, -7.5898),
    "Rabat":      ("RAB", 0.25, 34.0209, -6.8416),
    "Marrakech":  ("MAR", 0.20, 31.6295, -7.9811),
    "Tanger":     ("TAN", 0.15, 35.7595, -5.8340),
}

CATEGORIES = {
    # categorie: (prix moyen par article en MAD, noms possibles)
    "pizza":    (55,  ["Pizza Napoli", "Pizza Roma", "Bella Pizza", "Pizza Express"]),
    "tacos":    (35,  ["Tacos House", "O'Tacos", "Tacos King", "Tacos Express"]),
    "sushi":    (80,  ["Sushi Bar", "Tokyo Sushi", "Sakura", "Sushi Time"]),
    "marocain": (45,  ["Dar Tajine", "Chez Fatima", "La Medina", "Bab Couscous"]),
    "burger":   (50,  ["Burger Lab", "Smash Burger", "Big Burger", "Burger Club"]),
    "asiatique":(60,  ["Wok Asia", "Bangkok Street", "Pho House", "Asia Garden"]),
    "snack":    (30,  ["Snack Atlas", "Panini Corner", "Snack Star", "Fast Snack"]),
    "healthy":  (65,  ["Green Bowl", "Fresh Salad", "Healthy Box", "Poke Bowl"]),
}

STATUS_FLOW_CANCEL_RATE = 0.08   # ~8 % des commandes sont annulees


# ---------------------------------------------------------------------------
# Referentiel restaurants
# ---------------------------------------------------------------------------
def build_restaurants(rng):
    restaurants = []
    city_names = list(CITIES)
    weights = [CITIES[c][1] for c in city_names]
    cat_names = list(CATEGORIES)
    for i in range(1, N_RESTAURANTS + 1):
        city = rng.choices(city_names, weights)[0]
        category = rng.choice(cat_names)
        base_name = rng.choice(CATEGORIES[category][1])
        _, _, lat, lon = CITIES[city]
        restaurants.append({
            "restaurant_id": f"R-{i:03d}",
            "name": f"{base_name} {i:03d}",
            "city": city,
            "category": category,
            "latitude": round(lat + rng.uniform(-0.06, 0.06), 6),
            "longitude": round(lon + rng.uniform(-0.06, 0.06), 6),
        })
    return restaurants


def load_or_build_restaurants(path, rng):
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            return [json.loads(line) for line in f if line.strip()]
    return build_restaurants(rng)


# ---------------------------------------------------------------------------
# Generation des commandes
# ---------------------------------------------------------------------------
class OrderFactory:
    def __init__(self, restaurants, rng):
        self.rng = rng
        self.counter = 0
        self.by_city = {c: [r for r in restaurants if r["city"] == c] for c in CITIES}
        # popularite inegale des restaurants (quelques restaurants tres demandes)
        self.popularity = {c: [1.0 / (k + 1) ** 0.8 for k in range(len(rs))]
                           for c, rs in self.by_city.items()}
        # chaque client habite une ville et a quelques restaurants favoris
        city_names = list(CITIES)
        weights = [CITIES[c][1] for c in city_names]
        self.customers = {}
        for i in range(1, N_CUSTOMERS + 1):
            self.customers[f"C-{i:05d}"] = rng.choices(city_names, weights)[0]
        self.customer_ids = list(self.customers)
        self.favorites = {}

    def _pick_restaurant(self, customer_id, city):
        favs = self.favorites.setdefault(customer_id, [])
        if favs and self.rng.random() < 0.6:
            return self.rng.choice(favs)
        r = self.rng.choices(self.by_city[city], self.popularity[city])[0]
        if r not in favs and len(favs) < 4:
            favs.append(r)
        return r

    def new_order(self):
        self.counter += 1
        customer_id = self.rng.choice(self.customer_ids)
        city = self.customers[customer_id]
        resto = self._pick_restaurant(customer_id, city)
        items = self.rng.choices([1, 2, 3, 4, 5, 6], [20, 30, 25, 13, 8, 4])[0]
        unit = CATEGORIES[resto["category"]][0]
        amount = round(items * unit * self.rng.uniform(0.8, 1.3), 2)
        code = CITIES[city][0]
        return {
            "order_id": f"ORD-{self.counter:07d}",
            "restaurant_id": resto["restaurant_id"],
            "customer_id": customer_id,
            "city": city,
            "status": "CREATED",
            "amount_mad": amount,
            "items_count": items,
            "distance_km": round(min(15.0, self.rng.lognormvariate(1.1, 0.55)), 1),
            "courier_id": f"L-{code}-{self.rng.randint(1, COURIERS_PER_CITY):02d}",
        }

    def lifecycle(self, order):
        """Liste des statuts successifs d'une commande et delais (minutes) entre eux."""
        if self.rng.random() < STATUS_FLOW_CANCEL_RATE:
            if self.rng.random() < 0.6:
                return [("CREATED", 0), ("CANCELLED", self.rng.uniform(1, 10))]
            return [("CREATED", 0), ("PICKED_UP", self.rng.uniform(8, 25)),
                    ("CANCELLED", self.rng.uniform(2, 15))]
        travel = order["distance_km"] * self.rng.uniform(2.5, 5)
        return [("CREATED", 0), ("PICKED_UP", self.rng.uniform(8, 25)),
                ("DELIVERED", travel)]


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------------------
# Mode fichier : historique
# ---------------------------------------------------------------------------
def run_file(n, out, restaurants, rng, days):
    factory = OrderFactory(restaurants, rng)
    end = datetime.now(timezone.utc).replace(microsecond=0)
    start = end - timedelta(days=days)
    events = []
    while len(events) < n:
        order = factory.new_order()
        t = start + timedelta(seconds=rng.uniform(0, days * 86400))
        for status, delay in factory.lifecycle(order):
            t = t + timedelta(minutes=delay)
            ev = dict(order, status=status, event_time=iso(t))
            events.append(ev)
            if rng.random() < DUP_RATE:
                events.append(dict(ev))          # doublon
    events = events[:n]
    events.sort(key=lambda e: e["event_time"])
    # ~5 % en retard : l'evenement arrive plus tard dans le fichier que son event_time
    n_late = int(len(events) * LATE_RATE)
    for _ in range(n_late):
        i = rng.randrange(len(events))
        ev = events.pop(i)
        shift = rng.randint(1, 300)
        events.insert(min(len(events), i + shift), ev)
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        for ev in events:
            f.write(json.dumps(ev, ensure_ascii=False) + "\n")
    print(f"{len(events)} evenements ecrits dans {out}")


# ---------------------------------------------------------------------------
# Mode Kafka : temps reel
# ---------------------------------------------------------------------------
def run_kafka(rate, bootstrap, topic, restaurants, rng):
    from kafka import KafkaProducer   # pip install kafka-python

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    factory = OrderFactory(restaurants, rng)
    pending = []   # (instant d'envoi, evenement)
    sent = 0
    print(f"Envoi vers Kafka {bootstrap} topic '{topic}' a {rate} evt/s (Ctrl+C pour arreter)")
    try:
        while True:
            tick = time.time()
            now = datetime.now(timezone.utc)
            # nouvelles commandes : leurs etats suivants sont planifies dans le futur (acceleres x60)
            for _ in range(max(1, -(-rate // 3))):
                order = factory.new_order()
                t = tick
                for status, delay in factory.lifecycle(order):
                    t += delay          # 1 minute simulee = 1 seconde reelle
                    pending.append((t, dict(order, status=status)))
            pending.sort(key=lambda p: p[0])
            batch = 0
            while pending and pending[0][0] <= time.time() and batch < rate:
                _, ev = pending.pop(0)
                ev_time = now
                if rng.random() < LATE_RATE:   # livreur hors reseau
                    ev_time = now - timedelta(minutes=rng.uniform(1, MAX_LATE_MIN))
                ev["event_time"] = iso(ev_time)
                producer.send(topic, key=ev["order_id"], value=ev)
                sent += 1
                batch += 1
                if rng.random() < DUP_RATE:    # doublon
                    producer.send(topic, key=ev["order_id"], value=ev)
                    sent += 1
            producer.flush()
            if sent and sent % (rate * 10) < batch + 1:
                print(f"{sent} evenements envoyes")
            time.sleep(max(0, 1 - (time.time() - tick)))
    except KeyboardInterrupt:
        print(f"Arret. {sent} evenements envoyes au total.")
    finally:
        producer.flush()
        producer.close()


def main():
    p = argparse.ArgumentParser(description="Generateur de commandes FastFood.ma")
    p.add_argument("--mode", choices=["restaurants", "file", "kafka"], required=True)
    p.add_argument("--n", type=int, default=50000, help="nombre d'evenements (mode file)")
    p.add_argument("--rate", type=int, default=20, help="evenements par seconde (mode kafka)")
    p.add_argument("--days", type=int, default=30, help="periode couverte par l'historique")
    p.add_argument("--out", default=None, help="fichier de sortie")
    p.add_argument("--restaurants", default="data/restaurants.json")
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--topic", default="orders")
    args = p.parse_args()

    rng = random.Random(SEED)
    if args.mode == "restaurants":
        out = args.out or args.restaurants
        os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
        with open(out, "w", encoding="utf-8") as f:
            for r in build_restaurants(rng):
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
        print(f"{N_RESTAURANTS} restaurants ecrits dans {out}")
        return

    restaurants = load_or_build_restaurants(args.restaurants, random.Random(SEED))
    if args.mode == "file":
        run_file(args.n, args.out or "data/orders_history.jsonl", restaurants, rng, args.days)
    else:
        run_kafka(args.rate, args.bootstrap, args.topic, restaurants, random.Random())


if __name__ == "__main__":
    main()