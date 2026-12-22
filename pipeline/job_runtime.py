"""Small helpers shared by the job entry points (logging and command-line arguments)."""
import argparse
import logging
from datetime import date

from pipeline.settings import ENTITIES


def configure_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")


def parse_job_arguments(job_description: str, needs_entity: bool) -> argparse.Namespace:
    argument_parser = argparse.ArgumentParser(description=job_description)
    if needs_entity:
        argument_parser.add_argument("--entity", required=True, choices=ENTITIES)
    argument_parser.add_argument(
        "--batch-date", default=date.today().isoformat(),
        help="Date of the files to process (YYYY-MM-DD). Raw files must contain it in their name.",
    )
    return argument_parser.parse_args()
