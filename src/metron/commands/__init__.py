"""One module for each command added to ``metron``.

A module has ``add(sub)``: it adds its parsers to the argparse subparsers and returns ``{command: function}``.
Each function gets ``(options, assets, catalog, wrong)`` and returns the exit code.
"""
