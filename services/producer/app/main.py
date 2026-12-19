from __future__ import annotations

import logging
import sys

from .producer import main as producer_main
from .hybrid_producer import main as hybrid_main

if __name__ == "__main__":
    # Check command line arguments for mode
    if len(sys.argv) > 1 and sys.argv[1] == "--hybrid":
        # Remove --hybrid flag and run hybrid producer
        sys.argv.pop(1)
        hybrid_main()
    else:
        # Run original producer
        producer_main()