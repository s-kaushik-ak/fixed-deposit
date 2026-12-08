import json
import os

from iat_common.db import OracleDB
from iat_common.models.database import IATDBConfig
from iat_rag_retrieval.models import RetrievalQueryConfig
from iat_rag_retrieval.retriever import IATRAGRetriever

from local_embeddings import LocalQwenEmbeddings


def decode_metadata(value):
    if hasattr(value, "read"):
        value = value.read()

    if isinstance(value, (str, bytes, bytearray)):
        value = json.loads(value)

    if not isinstance(value, dict):
        raise TypeError("Expected a JSON metadata object.")

    return value


async def search_support_knowledge(question, limit=2, *, document_id=None):
    if not isinstance(question, str) or not question.strip():
        raise ValueError("Question must not be empty.")

    if not 1 <= limit <= 5:
        raise ValueError("Result limit must be between 1 and 5.")

    for name in ("IAT_IT_USER", "IAT_IT_PASSWORD", "IAT_IT_DSN"):
        if not os.environ.get(name):
            raise RuntimeError(f"Missing environment variable: {name}")

    if os.environ["IAT_IT_USER"].upper() != "IT_SUPPORT_APP":
        raise RuntimeError("Use the IT_SUPPORT_APP database user.")

    print("Generating local query embedding...")
    embeddings = LocalQwenEmbeddings()
    query_vector = await embeddings.aembed_query(question.strip())
    print("Query dimensions:", len(query_vector))

    database = OracleDB(
        config=IATDBConfig(
            user=os.environ["IAT_IT_USER"],
            password=os.environ["IAT_IT_PASSWORD"],
            dsn=os.environ["IAT_IT_DSN"],
            min_pool_size=1,
            max_pool_size=2,
        ),
        auth_config=None,
    )

    try:
        query_config = RetrievalQueryConfig(
            query="""
                SELECT
                    id AS CHUNK_ID,
                    text AS CONTENT,
                    1 - VECTOR_DISTANCE(
                        embedding,
                        TO_VECTOR(:query_vector, 1024, FLOAT32),
                        COSINE
                    ) AS SCORE,
                    metadata AS METADATA
                FROM FD_PDF_RULE_EMBEDDINGS
                WHERE (:document_id IS NULL
                       OR JSON_VALUE(metadata, '$.document_id') = :document_id)
                ORDER BY SCORE DESC, CHUNK_ID
                FETCH FIRST :result_limit ROWS ONLY
            """,
            params={
                "query_vector": json.dumps(query_vector),
                "result_limit": limit,
                "document_id": document_id,
            },
            id_col="CHUNK_ID",
            content_col="CONTENT",
            score_col="SCORE",
            additional_metadata_cols=["METADATA"],
            retrieval_source="fixed_deposit_oracle",
            retrieval_method="semantic",
        )

        print("Searching through IAT Retrieval SDK...")
        results = await IATRAGRetriever(
            db=database
        ).fetch_result_single_retrieval(query_config)

        passages = []
        for result in results:
            metadata = decode_metadata(result.result_metadata["METADATA"])
            passages.append({
                "chunk_id": result.id,
                "text": result.content,
                "similarity_score": result.score,
                "document_id": metadata["document_id"],
                "document_title": metadata["title"],
                "original_page": metadata["page_number"],
                "source_reference": metadata["source_reference"],
                "indexed_from": metadata.get("indexed_from"),
                "file_hash": metadata.get("file_hash"),
                "product": metadata.get("product_name"),
                "product_code": metadata.get("product_code"),
                "currency": metadata.get("currency"),
                "effective_from": metadata.get("effective_from"),
                "effective_to": metadata.get("effective_to"),
                "applicable_os": metadata.get("applicable_os", []),
                "excluded_os": metadata.get("excluded_os", []),
                "specialist_review_required_for": metadata.get(
                    "specialist_review_required_for", []
                ),
            })

        return {
            "status": "CANDIDATES" if passages else "INSUFFICIENT_EVIDENCE",
            "results": passages,
        }
    finally:
        closed = await database.close(force=True)
        if not closed:
            print("Warning: database pool cleanup reported a failure.")
