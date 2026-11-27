"""Regenerate the bundled JSON template, or write it to a supplied path."""

import argparse
from pathlib import Path

from .template import write_template


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "output",
        nargs="?",
        type=Path,
        default=Path(__file__).with_name("operations_submodel_template.json"),
    )
    args = parser.parse_args()
    write_template(args.output)


if __name__ == "__main__":
    main()
