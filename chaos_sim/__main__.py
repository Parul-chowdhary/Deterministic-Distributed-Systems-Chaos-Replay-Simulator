"""Module runner for `python -m chaos_sim`."""

import sys

from chaos_sim.runner import main

if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
