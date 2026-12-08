import argparse
import asyncio
import json
import re
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

from agent_pipeline.fixed_deposit_tool import calculate_maturity
from ingestion_pipeline.parser_class import read_sources
from retrieval_pipeline.document_sections import get_support_document_section
from retrieval_pipeline.helpdesk_retrieval import search_support_knowledge


SAMPLE = Path(__file__).resolve().parents[1] / "samples" / "FD-DEMO-001.json"
RULE_FIELDS = ("product_code", "currency", "effective_from", "effective_to",
               "source_reference", "file_hash")


def decimal_amount(value, label):
    try:
        amount = Decimal(str(value))
    except InvalidOperation as error:
        raise ValueError(f"{label} must be a number.") from error
    if not amount.is_finite() or amount < 0:
        raise ValueError(f"{label} must be a finite, nonnegative number.")
    return amount


def compounding_frequency(full_text):
    headings = re.findall(
        r"^[ \t]*2\.1[ \t]+(monthly|quarterly|annual)[ \t]+compounding[ \t]*$",
        full_text, re.IGNORECASE | re.MULTILINE,
    )
    if len(headings) != 1:
        raise ValueError("The PDF does not state one supported compounding frequency.")

    text = " ".join(full_text.casefold().split())
    standard_terms = (
        "gross maturity is principal multiplied by",
        "raised to the number of",
        "round gross maturity to two decimal places using half-up rounding",
        "subtract recorded deductions from rounded gross maturity",
    )
    if any(term not in text for term in standard_terms):
        raise ValueError("The PDF does not establish the calculator's rounding and deduction rules.")
    return headings[0].lower()


async def retrieve_applicable_rule(product, opened, currency, topic):
    matches = [
        rule for rule in read_sources()
        if rule["product_code"] == product and (currency is None or rule["currency"] == currency)
        and rule["approval_status"] == "APPROVED" and rule["ingestion_hold"] is False
        and date.fromisoformat(rule["effective_from"]) <= opened
        and (rule["effective_to"] is None or opened < date.fromisoformat(rule["effective_to"]))
    ]
    if len(matches) > 1 and currency is None:
        raise ValueError(f"Multiple rules apply to {product} on {opened}. Include the currency.")
    if len(matches) != 1:
        raise ValueError(f"Expected one applicable rule for {product} on {opened}. Found {len(matches)}.")
    rule = matches[0]
    document_id = rule["document_id"]

    result = await search_support_knowledge(
        f"{topic} for {product} in {rule['currency']}, opened on {opened}.",
        document_id=document_id,
    )
    passages = result["results"]
    if not passages:
        raise ValueError(f"No indexed PDF passages were found for {document_id}.")
    if any(
        passage["document_id"] != document_id
        or passage["indexed_from"] != "pdf"
        or passage["original_page"] not in rule["retained_pdf_pages"]
        or any(passage.get(field) != rule[field] for field in RULE_FIELDS)
        for passage in passages
    ):
        raise ValueError(f"The retrieved evidence does not match the registered PDF for {document_id}.")

    page_numbers = sorted({passage["original_page"] for passage in passages})
    pages = [get_support_document_section(document_id, page) for page in page_numbers]
    return rule, pages


async def product_rule_answer(product_code, opened_on, topic, currency=None):
    product = product_code.strip().upper()
    if not product:
        raise ValueError("Enter a product code such as FD-REGULAR.")
    try:
        opened = date.fromisoformat(opened_on.strip())
    except ValueError as error:
        raise ValueError("Enter the deposit opening date as YYYY-MM-DD.") from error

    topic = topic.strip().lower()
    if topic not in {"compounding", "rounding", "deductions", "overview"}:
        raise ValueError("Ask about compounding, rounding, deductions, or the rule overview.")
    rule, pages = await retrieve_applicable_rule(
        product, opened, (currency or "").strip().upper() or None, topic
    )
    full_text = "\n".join(page["text"] for page in pages)
    sections = re.split(r"(?m)^\s*2\.(1|2)[ \t]+[^\n]+\n", full_text)
    details = {}
    for number, body in zip(sections[1::2], sections[2::2]):
        body = re.split(r"(?m)^.*\bPage \d+ of \d+\s*$", body, maxsplit=1)[0]
        details[number] = " ".join(body.split())

    paragraphs = []
    if topic in {"compounding", "overview"} and details.get("1"):
        paragraphs.append(details["1"])
    if topic in {"rounding", "deductions", "overview"} and details.get("2"):
        sentences = re.split(r"(?<=[.!?])\s+", details["2"])
        if topic == "rounding":
            sentences = [line for line in sentences if re.search(r"\bround(?:ed|ing)?\b", line, re.I)]
        elif topic == "deductions":
            sentences = [line for line in sentences if re.search(r"\bdeductions?\b", line, re.I)]
        if sentences:
            paragraphs.append(" ".join(sentences))
    if not paragraphs:
        raise ValueError(f"The retrieved rule pages do not give a clear answer about {topic}.")

    return "\n".join([
        *paragraphs,
        "",
        f"Product: {product} ({rule['currency']})",
        f"Opening date: {opened}",
        f"Product rule: {rule['document_id']} ({rule['source_reference']})",
        f"Original PDF pages used: {', '.join(str(page['original_page']) for page in pages)}",
    ])


def read_certificate(path, *, expected_certificate_id=None):
    certificate = json.loads(Path(path).read_text(encoding="utf-8-sig"), parse_float=Decimal)
    if not isinstance(certificate, dict):
        raise ValueError("The certificate must be a JSON object.")
    if expected_certificate_id is not None:
        actual_id = certificate.get("certificate_id")
        if not actual_id:
            raise ValueError(f"{Path(path).name} is missing its certificate ID.")
        if actual_id != expected_certificate_id:
            raise ValueError(
                f"Requested certificate {expected_certificate_id}, but {Path(path).name} "
                f"contains certificate ID {actual_id}."
            )
    return certificate


async def reconcile_case(path, *, expected_certificate_id=None):
    certificate = read_certificate(path, expected_certificate_id=expected_certificate_id)
    required = ("certificate_id", "product_code", "currency", "opened_on",
                "principal", "annual_rate_percent", "tenure_months")
    missing = [name for name in required if certificate.get(name) in (None, "")]
    if missing:
        raise ValueError(f"Missing certificate fields: {', '.join(missing)}.")

    opened = date.fromisoformat(certificate["opened_on"])
    product, currency = certificate["product_code"], certificate["currency"]
    rule, pages = await retrieve_applicable_rule(
        product, opened, currency, "Compounding frequency, maturity calculation, rounding and deductions"
    )
    document_id = rule["document_id"]
    page_numbers = [page["original_page"] for page in pages]
    frequency = compounding_frequency("\n".join(page["text"] for page in pages))
    certificate_frequency = certificate.get("compounding_frequency")
    if certificate_frequency not in (None, "") and certificate_frequency != frequency:
        raise ValueError("The certificate's compounding frequency conflicts with the applicable PDF rule.")

    principal = decimal_amount(certificate["principal"], "Principal")
    rate = decimal_amount(certificate["annual_rate_percent"], "Annual interest rate")
    months = certificate["tenure_months"]
    if principal == 0 or type(months) is not int or months < 1:
        raise ValueError("Principal and tenure must be positive, with tenure in whole months.")

    entries = certificate.get("deductions")
    deductions = None
    if entries is not None:
        if not isinstance(entries, list) or any(not isinstance(entry, dict) for entry in entries):
            raise ValueError("Deduction details must be a list of recorded amounts.")
        if all(entry.get("amount") not in (None, "") for entry in entries):
            deductions = sum(
                (decimal_amount(entry["amount"], "Deduction amount") for entry in entries),
                Decimal("0.00"),
            )

    gross, net = calculate_maturity(principal, rate, months, frequency, deductions)
    payout_value = certificate.get("recorded_payout")
    payout = None if payout_value in (None, "") else decimal_amount(payout_value, "Recorded payout")

    lines = [
        f"Certificate: {certificate['certificate_id']} ({Path(path).name})",
        f"Product rule: {document_id} ({rule['source_reference']})",
        f"Original PDF pages used: {', '.join(map(str, page_numbers))}",
        f"Principal amount: {currency} {principal:,.2f}",
        f"Annual interest rate: {rate:f}%",
        f"Compounding: {frequency}",
        f"Gross maturity: {currency} {gross:,.2f}",
    ]
    if payout is not None:
        lines.append(f"Recorded payout: {currency} {payout:,.2f}")
    if net is not None and net < 0:
        raise ValueError("Recorded deductions exceed gross maturity.")
    if net is not None:
        lines.append(f"Recorded deductions: {currency} {deductions:,.2f}")
        for entry in entries:
            label = entry.get("label") or "Deduction"
            amount = decimal_amount(entry["amount"], "Deduction amount")
            reason = entry.get("reason") or "unspecified in the certificate"
            lines.append(f"  - {label}: {currency} {amount:,.2f} (reason: {reason})")
        lines.append(f"Expected net payout: {currency} {net:,.2f}")

    missing = []
    if net is None:
        missing.append("deduction details")
    if payout is None:
        missing.append("recorded payout")
    if missing:
        lines.append(f"Review required. Missing: {', '.join(missing)}.")
    else:
        difference = net - payout
        lines.append(f"Difference (expected minus recorded): {currency} {difference:,.2f}")
        if difference == 0:
            lines.append("Payout matches the expected amount after recorded deductions.")
        else:
            lines.append("Review required. The recorded deductions do not explain the remaining difference.")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description="Reconcile a fictional deposit against an indexed PDF rule.")
    parser.add_argument("certificate", type=Path, nargs="?", default=SAMPLE)
    args = parser.parse_args()
    try:
        print(asyncio.run(reconcile_case(args.certificate)))
    except (OSError, TypeError, ValueError, RuntimeError, InvalidOperation) as error:
        parser.exit(1, f"Review required. {error}\n")


if __name__ == "__main__":
    main()
