from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path

import pdfplumber
from iat_rag_ingestion.components.parsers.base import BaseParser
from iat_rag_ingestion.config.config_manager import ParserConfig
from iat_rag_ingestion.models.document_models import DocumentStructure, ParsedDocument, RawDocument


ROOT = Path(__file__).resolve().parents[1]
KB = ROOT / "knowledge-base"


def read_sources():
    sources = json.loads((KB / "sources.json").read_text(encoding="utf-8-sig"))
    if not isinstance(sources, list) or not sources:
        raise ValueError("The source register must contain at least one PDF.")

    for key in ("document_id", "filename"):
        values = [source[key] for source in sources]
        if len(values) != len(set(values)):
            raise ValueError(f"Duplicate {key} in the source register.")

    return sources


def rule_pdf_path(filename):
    path = (KB / filename).resolve()
    if path.parent != KB.resolve() or path.suffix.lower() != ".pdf":
        raise ValueError(f"Unexpected PDF location: {path}")
    return path


def extract_rule_pages(source, content, original_page=None):
    """Verify a registered PDF and extract its retained pages or one requested page."""
    filename = source["filename"]
    if source.get("approval_status") != "APPROVED" or source.get("ingestion_hold") is not False:
        raise ValueError(f"PDF is not approved for ingestion: {filename}")
    if not isinstance(content, bytes):
        raise ValueError(f"Expected PDF bytes: {filename}")
    if sha256(content).hexdigest() != source["file_hash"].lower():
        raise ValueError(f"PDF checksum mismatch: {filename}")

    retained = source["retained_pdf_pages"]
    if (
        not isinstance(retained, list)
        or not retained
        or any(type(number) is not int or number < 1 for number in retained)
        or len(set(retained)) != len(retained)
    ):
        raise ValueError(f"Invalid retained page numbers: {filename}")
    if original_page is not None and original_page not in retained:
        raise ValueError("Page is outside the reviewed content.")

    pages = {}
    selected = sorted(retained) if original_page is None else [original_page]
    with pdfplumber.open(BytesIO(content)) as pdf:
        for number in selected:
            if number > len(pdf.pages):
                raise ValueError(f"Page {number} is outside {filename}.")
            text = (pdf.pages[number - 1].extract_text() or "").strip()
            if not text:
                raise ValueError(f"No extractable text on page {number} of {filename}.")
            pages[number] = text
    return pages


class CustomPDFParser(BaseParser):
    def __init__(self, config: ParserConfig):
        super().__init__()

    def parse(self, document: RawDocument) -> ParsedDocument:
        path = rule_pdf_path(Path(document.metadata["path"]).resolve())
        source = next(
            (item for item in read_sources() if item["filename"] == path.name),
            None,
        )
        if source is None:
            raise ValueError(f"PDF is missing from sources.json: {path.name}")

        pages = extract_rule_pages(source, document.content)
        metadata = {**document.metadata, **source, "indexed_from": "pdf"}
        structures = [
            DocumentStructure(
                structure_type="text",
                content=text,
                metadata={**metadata, "page_number": number},
            )
            for number, text in pages.items()
        ]
        return ParsedDocument(id=document.id, structures=structures, metadata=metadata)
