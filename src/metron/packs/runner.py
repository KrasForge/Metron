"""Runs one function of a pack; see code.py, which starts this file. It imports nothing of Metron."""

import json
import resource
import runpy
import sys


def main() -> None:
    code, name, work, memory, largest, seconds = sys.argv[1:]
    for what, limit in ((resource.RLIMIT_AS, memory), (resource.RLIMIT_FSIZE, largest), (resource.RLIMIT_CPU, seconds),
                        (resource.RLIMIT_CORE, 0)):
        resource.setrlimit(what, (int(limit), int(limit)))
    function = runpy.run_path(code)[name]
    if name == "fetch":
        with open(f"{work}/in", encoding="utf-8") as stream:
            function(json.load(stream), f"{work}/out")
        return
    with open(f"{work}/in", encoding="utf-8") as pairs, open(f"{work}/out", "w", encoding="utf-8") as scores:
        for line in pairs:
            number, a, b = json.loads(line)
            score = function(a, b)
            if score is not None and not 0 <= score <= 1:
                raise ValueError(f"{name}() gave {score}, not a number from 0 to 1")
            scores.write(f"{number},{'' if score is None else float(score)}\n")


if __name__ == "__main__":
    main()
