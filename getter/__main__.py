"""``python3 -m getter`` — equivalent to ``bin/getter``."""

import sys

from .cli import main

if __name__ == "__main__":
    sys.exit(main())
