"""Train and serve a small, reproducible model from synthetic data."""

import json
import math
import os
import random
import re
import statistics
from collections import Counter
from functools import lru_cache
from pathlib import Path

RULES = {
    "5411": "groceries",
    "5812": "dining",
    "5541": "fuel",
    "5942": "shopping",
    "5912": "health",
}
EXAMPLES = {
    "groceries": ("fresh market", "fruit market", "grocery store", "organic grocery"),
    "dining": ("کافه یاس", "کافه بهار", "cafe garden", "cafe restaurant"),
    "fuel": ("city fuel", "metro fuel", "station diesel", "fuel station"),
    "shopping": ("parcel books", "central books", "parcel shop", "book shop"),
    "health": ("well pharmacy", "care pharmacy", "health clinic", "pharmacy clinic"),
}
AMOUNT_BINS = (25, 100, 250, 500)
DEFAULT_MODEL = Path(__file__).with_name("category_model.json")


def words(text: str) -> list[str]:
    return re.findall(r"[^\W\d_]+", text.casefold())


def band(amount: float) -> str:
    return str(sum(amount > boundary for boundary in AMOUNT_BINS))


def proportions(values) -> dict[str, float]:
    counts = Counter(values)
    total = sum(counts.values())
    return {key: value / total for key, value in counts.items()} if total else {}


def predict(model: dict, name: str) -> str:
    names = words(name)
    vocabulary_size = model["vocabulary_size"] + 1
    scores = {}
    for category, data in model["classes"].items():
        denominator = data["tokens"] + vocabulary_size
        scores[category] = math.log(data["prior"]) + sum(
            math.log((data["words"].get(word, 0) + 1) / denominator) for word in names
        )
    return max(scores, key=lambda category: scores[category])


def build_model() -> dict:
    rng = random.Random(12)
    rows = []
    for day in range(50):
        for index, (category, examples) in enumerate(EXAMPLES.items()):
            # Hold out the latest days and vary the merchant alias within each class.
            name = examples[(day + index) % len(examples)]
            amount = rng.randint(1, 500) + rng.randrange(100) / 100
            rows.append((day, category, name, amount))
    training = [row for row in rows if row[0] < 40]
    evaluation = [row for row in rows if row[0] >= 40]
    vocabulary: set[str] = set()
    classes = {}
    for category in EXAMPLES:
        matching = [row for row in training if row[1] == category]
        terms = Counter(word for _, _, name, _ in matching for word in words(name))
        vocabulary.update(terms)
        classes[category] = {
            "prior": len(matching) / len(training),
            "words": dict(terms),
            "tokens": terms.total(),
        }
    log_amounts = [math.log1p(row[3]) for row in training]
    model = {
        "version": "synthetic-nb-v1",
        "classes": classes,
        "vocabulary_size": len(vocabulary),
        "fraud_amount": {"mu": statistics.mean(log_amounts), "sigma": statistics.stdev(log_amounts)},
        "baseline": {
            "amount": proportions(band(row[3]) for row in training),
            "category": proportions(row[1] for row in training),
        },
    }
    truth = [row[1] for row in evaluation]
    predicted = [predict(model, row[2]) for row in evaluation]
    f1 = []
    for category in EXAMPLES:
        true_count = truth.count(category)
        predict_count = predicted.count(category)
        correct = sum(t == p == category for t, p in zip(truth, predicted, strict=True))
        f1.append(2 * correct / (true_count + predict_count))
    model["metrics"] = {
        "training_rows": len(training),
        "holdout_rows": len(evaluation),
        "macro_f1": round(statistics.mean(f1), 4),
    }
    return model


@lru_cache(maxsize=1)
def load_model() -> dict:
    configured = os.getenv("MINIBANK_MODEL_PATH")
    if configured or DEFAULT_MODEL.is_file():
        return json.loads(Path(configured or DEFAULT_MODEL).read_text(encoding="utf-8"))
    return build_model()


def train(output: Path) -> dict:
    model = build_model()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(model, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return model["metrics"]


def categorize(name: str, mcc: str | None) -> tuple[str, str, str]:
    model = load_model()
    if mcc in RULES:
        return RULES[mcc], "rule", model["version"]
    if not any(set(words(name)) & data["words"].keys() for data in model["classes"].values()):
        return "other", "model", model["version"]
    return predict(model, name), "model", model["version"]


def fraud_score(amount) -> float:
    settings = load_model()["fraud_amount"]
    return statistics.NormalDist(**settings).cdf(math.log1p(float(amount)))


def psi(reference: dict[str, float], observed: dict[str, float]) -> float:
    buckets = reference.keys() | observed.keys()
    divergence = 0.0
    for key in buckets:
        p = max(reference.get(key, 0), 0.0001)
        q = max(observed.get(key, 0), 0.0001)
        divergence += (q - p) * math.log(q / p)
    return divergence
