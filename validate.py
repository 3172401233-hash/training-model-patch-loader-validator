#!/usr/bin/env python3
"""Top-level validator entry point.

Examples:
    python3 validate.py acceptance --profile quick
    python3 -m unittest discover -s tests -v
"""

from model_patch_loader.cli import main


if __name__ == "__main__":
    raise SystemExit(main())
