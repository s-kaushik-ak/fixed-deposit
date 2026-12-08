"""Run the fixed-deposit PDF ingestion pipeline."""

import asyncio

from ingestion_pipeline.run_ingestion import main


if __name__ == "__main__":
    asyncio.run(main())
