import json


def fetch(settings, target):
    with open(target, "w", encoding="utf-8") as stream:
        json.dump([{"country": c, "fee": n * 10} for n, c in enumerate(settings["countries"], 1)], stream)
