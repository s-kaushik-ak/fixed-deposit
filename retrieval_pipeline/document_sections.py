from ingestion_pipeline.parser_class import extract_rule_pages, read_sources, rule_pdf_path


def get_support_document_section(document_id, original_page):
    if type(original_page) is not int or original_page < 1:
        raise ValueError("Original page must be a positive integer.")

    source = next(
        (item for item in read_sources() if item["document_id"] == document_id),
        None,
    )
    if source is None:
        raise ValueError("Unknown document ID.")

    path = rule_pdf_path(source["filename"])
    pages = extract_rule_pages(source, path.read_bytes(), original_page)

    return {
        "document_id": document_id,
        "document_title": source["title"],
        "original_page": original_page,
        "text": pages[original_page],
        "source_reference": source["source_reference"],
        "product": source["product_name"],
        "applicable_os": source.get("applicable_os", []),
        "excluded_os": source.get("excluded_os", []),
        "specialist_review_required_for": source.get(
            "specialist_review_required_for",
            [],
        ),
    }
