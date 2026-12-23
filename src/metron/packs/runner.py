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
    with open(f"{work}/in", encoding="utf-8") as stream:
        function(json.load(stream), f"{work}/out")


if __name__ == "__main__":
    main()
