from iat_rag_ingestion.components.parsers.parser_factory import ParserFactory
from iat_rag_ingestion.components.parsers.parser_processor import ParserProcessor
from iat_rag_ingestion.models.document_models import ParsingStrategy

from ingestion_pipeline.parser_class import CustomPDFParser


def register_pdf_parser():
    ParserFactory._parsers[ParsingStrategy.PDF.value] = CustomPDFParser


class RegisteredPDFParserProcessor(ParserProcessor):
    def _parse_document(self, raw_doc, config, logging_config=None):
        # Windows starts a new Python process for parser workers.
        register_pdf_parser()
        return super()._parse_document(raw_doc, config, logging_config)
