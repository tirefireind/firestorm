"""Launch the Firestorm web console outside the application package directory."""

import argparse

from firestorm.app import main

if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__).parse_args()
    main()
