import asyncio
import re
from datetime import date

from iat_agent.lambdas.lambda_type import LambdaFunction

from agent_pipeline.run_deposit_case import SAMPLE, product_rule_answer, read_certificate, reconcile_case
from ingestion_pipeline.parser_class import read_sources


class ReconcileDeposit(LambdaFunction):
    def __call__(self, certificate_id: str) -> str:
        certificate_id = certificate_id.strip().upper()
        if not re.fullmatch(r"[A-Z0-9]+(?:-[A-Z0-9]+)*", certificate_id):
            return "Review required. Enter a certificate ID such as FD-DEMO-001."

        path = SAMPLE.parent / f"{certificate_id}.json"
        if not path.is_file():
            return f"Review required. Certificate {certificate_id} was not found."

        try:
            return asyncio.run(reconcile_case(path, expected_certificate_id=certificate_id))
        except ValueError as error:
            return f"Review required. {error}"



def list_deposit_products(as_of=None):
    try:
        effective_on = date.fromisoformat(as_of) if as_of else date.today()
    except ValueError as error:
        raise ValueError("Enter an effective date as YYYY-MM-DD.") from error

    products = {}
    for rule in read_sources():
        if (
            rule["category"] == "FIXED_DEPOSIT"
            and rule["approval_status"] == "APPROVED"
            and rule["ingestion_hold"] is False
            and date.fromisoformat(rule["effective_from"]) <= effective_on
            and (rule["effective_to"] is None or effective_on < date.fromisoformat(rule["effective_to"]))
        ):
            key = (rule["product_code"], rule["currency"])
            pages = ", ".join(map(str, rule["retained_pdf_pages"]))
            products.setdefault(key, set()).add(
                f"{rule['product_name']} ({key[0]}, {key[1]})"
                f" | {rule['document_id']}, PDF page(s) {pages}"
            )

    if not products:
        return f"The demo catalog has no approved fixed-deposit rules in effect on {effective_on}."
    count = len(products)
    lines = [
        f"Demo catalog ({effective_on})",
        f"Products listed: {count}",
    ]
    for key in sorted(products):
        lines.extend(f"- {entry}" for entry in sorted(products[key]))
    return "\n".join(lines)


def list_deposit_certificates():
    certificates = []
    issues = []
    for path in sorted(SAMPLE.parent.glob("*.json")):
        try:
            certificate = read_certificate(path, expected_certificate_id=path.stem)
        except (OSError, ValueError):
            issues.append(path.name)
            continue

        product = certificate.get("product_code")
        currency = certificate.get("currency")
        terms = ", ".join(str(value) for value in (product, currency) if value)
        item = f"- {certificate['certificate_id']}"
        if terms:
            item += f" ({terms})"
        certificates.append(item)

    lines = [f"Certificates listed: {len(certificates)}", *certificates]
    if issues:
        lines.append(f"Review required. Check these certificate files: {', '.join(issues)}.")
    return "\n".join(lines)


class ListDepositCertificates(LambdaFunction):
    def __call__(self) -> str:
        return list_deposit_certificates()


class ListDepositProducts(LambdaFunction):
    def __call__(self, as_of: str | None = None) -> str:
        try:
            return list_deposit_products(as_of)
        except ValueError as error:
            return f"Review required. {error}"


class LookupProductRule(LambdaFunction):
    def __call__(self, product_code: str, opened_on: str | None = None, topic: str = "overview",
                 currency: str | None = None) -> str:
        if not product_code:
            return "Review required. Include the product code, such as FD-REGULAR."
        try:
            return asyncio.run(
                product_rule_answer(product_code, opened_on or date.today().isoformat(), topic, currency)
            )
        except ValueError as error:
            return f"Review required. {error}"
