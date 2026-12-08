import asyncio
import json
import os
from collections import Counter

import oracledb

from iat_rag_ingestion.components.indexers.base import BaseIndexer
from iat_rag_ingestion.components.indexers.oracle_indexer import OracleVectorIndexer
from iat_rag_ingestion.core.core import IATIngestionPipeline

from ingestion_pipeline.custom_registration import RegisteredPDFParserProcessor
from ingestion_pipeline.parser_class import KB, ROOT, read_sources
from local_embeddings import LocalQwenEmbeddings


class LocalOracleIndexer(OracleVectorIndexer):
    def __init__(self, config, db_config):
        # Initialize the base component without constructing
        # OracleVectorIndexer's default OCI embedding client.
        BaseIndexer.__init__(self)

        self.config = config
        self.db_config = db_config
        self.db_table_name = db_config.embeddings_table_name

        self.embeddings = LocalQwenEmbeddings()
        self.lexical_config = None

        self.stats = {
            "total_chunks": 0,
            "indexed_chunks": 0,
            "failed_chunks": 0,
        }

    async def _embed_documents_with_auth_retry(self, texts):
        return await self.embeddings.aembed_documents(texts)

    def _reload_embeddings_client(self):
        self.embeddings = LocalQwenEmbeddings()

    async def cleanup(self):
        # The local adapter closes its HTTP client after each call.
        pass


class FixedDepositPDFPipeline(IATIngestionPipeline):
    def with_parser(self):
        self._parser = RegisteredPDFParserProcessor(
            self.config_manager.parser_config,
            self.config_manager.validator_config,
            self._source_config,
            self.config_manager.logging_config,
        )
        return self

    def with_indexer(self):
        config = self.config_manager.indexing_config
        database = self.config_manager.config.databases[config.vector_store]
        self._indexer = LocalOracleIndexer(config, database)
        return self



def connect_database():
    return oracledb.connect(
        user=os.environ["IAT_IT_USER"],
        password=os.environ["IAT_IT_PASSWORD"],
        dsn=os.environ["IAT_IT_DSN"],
    )


def check_destination():
    with connect_database() as connection:
        with connection.cursor() as cursor:
            cursor.execute("""
                SELECT USER, SYS_CONTEXT('USERENV', 'CON_NAME')
                FROM dual
            """)
            user, container = cursor.fetchone()

            print("Connected user:", user)
            print("Container:", container)

            if user != "IT_SUPPORT_APP" or container != "FREEPDB1":
                raise RuntimeError(
                    "Use IT_SUPPORT_APP in FREEPDB1."
                )

            cursor.execute("""
                SELECT COUNT(*)
                FROM FD_PDF_RULE_EMBEDDINGS
            """)
            rows = cursor.fetchone()[0]

            if rows:
                raise RuntimeError(
                    f"The destination already contains {rows} rows. "
                    "This initial-ingestion runner requires an empty "
                    "table. No existing data was changed."
                )


def decode_json(value):
    if hasattr(value, "read"):
        value = value.read()

    if isinstance(value, (str, bytes, bytearray)):
        value = json.loads(value)

    if not isinstance(value, dict):
        raise TypeError("Expected a JSON metadata object.")

    return value


def verify_ingestion(sources, indexed_count=None):
    source_map = {
        source["document_id"]: source
        for source in sources
    }

    expected_pages = {
        (source["document_id"], page)
        for source in sources
        for page in source["retained_pdf_pages"]
    }
    counts = Counter()
    stored_pages = set()
    unique_chunks = set()
    total = 0

    with connect_database() as connection:
        with connection.cursor() as cursor:
            cursor.execute("""
                SELECT text,
                       metadata,
                       VECTOR_DIMENSION_COUNT(embedding)
                FROM FD_PDF_RULE_EMBEDDINGS
            """)

            for text, metadata, dimensions in cursor:
                if hasattr(text, "read"):
                    text = text.read()

                metadata = decode_json(metadata)
                document_id = metadata["document_id"]

                if dimensions != 1024:
                    raise RuntimeError("Stored vector dimension mismatch.")

                if not isinstance(text, str) or not text.strip():
                    raise RuntimeError("An empty text chunk was stored.")

                if document_id not in source_map:
                    raise RuntimeError("Unexpected document in the table.")

                source = source_map[document_id]
                page = metadata["page_number"]

                if page not in source["retained_pdf_pages"]:
                    raise RuntimeError("Invalid stored original page.")

                for key in ("source_reference", "product_code", "currency",
                            "effective_from", "effective_to"):
                    if metadata.get(key) != source[key]:
                        raise RuntimeError(
                            f"Stored rule metadata mismatch for {document_id}: {key}."
                        )

                if metadata.get("indexed_from") != "pdf":
                    raise RuntimeError(f"Stored rule was not indexed directly from PDF: {document_id}.")

                stored_pages.add((document_id, page))

                key = (document_id, page, text)

                if key in unique_chunks:
                    raise RuntimeError("Duplicate document chunk found.")

                unique_chunks.add(key)
                counts[document_id] += 1
                total += 1

    if not total:
        raise RuntimeError("No product-rule chunks were stored.")

    missing_pages = expected_pages - stored_pages
    if missing_pages:
        raise RuntimeError(f"Missing indexed rule pages: {sorted(missing_pages)}.")

    if indexed_count is not None and total != indexed_count:
        raise RuntimeError(
            f"Oracle contains {total} chunks but the indexer reported {indexed_count}."
        )

    print("\nDatabase verification passed.")

    for document_id, count in sorted(counts.items()):
        print(f"{document_id}: {count} chunks")

    print("Total stored chunks:", total)
    print("Vector dimensions: 1024")


async def main():
    os.chdir(ROOT)

    for name in (
        "IAT_IT_USER",
        "IAT_IT_PASSWORD",
        "IAT_IT_DSN",
    ):
        if not os.environ.get(name):
            raise RuntimeError(
                f"Missing environment variable: {name}"
            )

    sources = read_sources()

    for source in sources:
        if (
            source.get("category") != "FIXED_DEPOSIT"
            or not source.get("product_code")
            or not source.get("currency")
            or not source.get("effective_from")
            or "effective_to" not in source
            or not source.get("retained_pdf_pages")
        ):
            raise RuntimeError(
                f"Expected registered fixed-deposit rule metadata for {source['document_id']}."
            )

    expected_files = {
        (KB / source["filename"]).resolve()
        for source in sources
    }
    actual_files = {
        path.resolve()
        for path in KB.glob("*.pdf")
        if path.is_file()
    }

    if actual_files != expected_files:
        raise RuntimeError(
            "The product-rule PDFs do not match sources.json."
        )

    check_destination()

    toolkit = await (
        FixedDepositPDFPipeline(
            config_path=ROOT / "ingestion_pipeline" / "ingestion_config.yaml"
        )
        .with_loader(source_name="product_rule_pdfs")
        .with_parser()
        .with_chunker()
        .with_indexer()
        .build()
    )

    print("\nStarting IAT ingestion from product-rule PDFs...")

    # The SDK closes its resources after processing.
    await toolkit.process_documents_in_batches()

    print("\nIndexer statistics:", toolkit.indexer.stats)

    if toolkit.indexer.stats["failed_chunks"]:
        raise RuntimeError(
            "Some chunks failed indexing. Inspect the SDK logs."
        )

    verify_ingestion(sources, indexed_count=toolkit.indexer.stats["indexed_chunks"])


if __name__ == "__main__":
    asyncio.run(main())