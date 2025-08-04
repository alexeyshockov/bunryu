import logging
import multiprocessing as mp
import time

import rich_click as click

from .app import TransferProgress, WorkerPool
from .progress_monitor import progress_monitor
from .transfer_config import read_transfer_config


@click.command()
@click.argument("transfer_config_path", type=click.Path(exists=True, dir_okay=False))
def main(transfer_config_path):
    mp.set_start_method("spawn")
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("botocore.credentials").setLevel(logging.WARNING)

    logger = logging.getLogger("bq_to_dynamo")

    transfer_config = read_transfer_config(transfer_config_path)
    stats = TransferProgress()

    logger.info("Preparing the worker pool...")
    workers = WorkerPool.create(transfer_config, stats)

    logger.info("Starting the transfer...")
    stats.start()
    workers.start()

    time.sleep(1.0)  # Give the pool some time to initialize

    try:
        with progress_monitor(stats, workers) as monitor:
            while workers.is_any_alive():
                time.sleep(1.0)
                monitor.update()
    except KeyboardInterrupt:
        logger.info("Aborted, shutting down gracefully")
        # Workers will handle the shutdown themselves


if __name__ == "__main__":
    main()
