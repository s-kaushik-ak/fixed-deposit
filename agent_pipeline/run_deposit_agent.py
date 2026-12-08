import argparse
import asyncio
import logging
import re
from datetime import date
from pathlib import Path

import yaml
from iat_agent.interfaces.interfaces import ConfigCrate, InputCrate
from iat_agent.pipelines.pipeline import IATAgentPipeline
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage


from agent_pipeline.deposit_agent_tools import list_deposit_certificates, list_deposit_products
from agent_pipeline.run_deposit_case import SAMPLE, decimal_amount, product_rule_answer, read_certificate


CONFIG_PATH = Path(__file__).with_name("deposit_agent_config.yaml")
CERTIFICATE_ID = re.compile(r"(?<![\w-])FD-DEMO-\d+(?![\w-])", re.I)


def certificate_fact_answer(question):
    asks_principal = re.search(r"\b(?:principal|original deposit(?: amount)?|amount deposited)\b", question, re.I)
    asks_rate = re.search(r"\b(?:interest rates?|annual rate|nominal rate)\b", question, re.I)
    asks_other_details = re.search(
        r"\b(?:reconcil\w*|maturity|payout|deduct\w*|effective|monthly|quarterly|per quarter|per month)\b",
        question, re.I,
    )
    ids = {match.upper() for match in CERTIFICATE_ID.findall(question)}
    if not (asks_principal or asks_rate) or asks_other_details or len(ids) != 1:
        return None

    certificate_id = ids.pop()
    path = SAMPLE.parent / f"{certificate_id}.json"
    facts = []
    fields = []
    try:
        certificate = read_certificate(path, expected_certificate_id=certificate_id)
        if asks_principal:
            amount = certificate.get("principal")
            currency = certificate.get("currency")
            if amount in (None, "") or not currency:
                raise ValueError(f"{path.name} is missing its principal amount or currency.")
            principal = decimal_amount(amount, "Principal amount")
            facts.append(f"Principal amount: {currency} {principal:,.2f}")
            fields.append("principal")
        if asks_rate:
            value = certificate.get("annual_rate_percent")
            if value in (None, ""):
                raise ValueError(f"{path.name} is missing its annual interest rate.")
            rate = decimal_amount(value, "Annual interest rate")
            facts.append(f"Annual interest rate: {rate:f}%")
            fields.append("annual_rate_percent")
    except FileNotFoundError:
        return f"Review required. Certificate {certificate_id} was not found."
    except ValueError as error:
        return f"Review required. {error}"

    return "\n".join([
        *facts,
        f"Certificate: {certificate_id}",
        f"Certificate source: {path.name} ({', '.join(fields)})",
    ])


async def direct_product_rule_answer(question):
    products = {
        match.upper()
        for match in re.findall(r"(?<![\w-])FD-[A-Z][A-Z0-9-]*(?![\w-])", question, re.I)
    }
    if len(products) != 1 or CERTIFICATE_ID.search(question):
        return None

    topics = [
        topic for topic, pattern in (
            ("compounding", r"\bcompound(?:ed|ing|s)?\b"),
            ("rounding", r"\bround(?:ed|ing|s)?\b"),
            ("deductions", r"\b(?:deduct(?:ions?|ed|s)?|withhold(?:ing)?|withheld|service charges?)\b"),
        )
        if re.search(pattern, question, re.I)
    ]
    if not topics:
        return None

    dates = set(re.findall(r"\b\d{4}-\d{2}-\d{2}\b", question))
    if len(dates) > 1 or (not dates and re.search(r"\b(?:opened|as of|\d{4})\b", question, re.I)):
        return None

    opened_on = dates.pop() if dates else date.today().isoformat()
    currency = re.search(r"\b(?:currency\s+|in\s+)([A-Z]{3})\b", question)
    try:
        return await product_rule_answer(
            products.pop(), opened_on, topics[0] if len(topics) == 1 else "overview",
            currency.group(1) if currency else None,
        )
    except ValueError as error:
        return f"Review required. {error}"


async def ask_deposit_agent(question):
    fact_answer = certificate_fact_answer(question)
    if fact_answer is not None:
        return fact_answer

    asks_catalog = re.search(r"\b(?:available|offer(?:s|ed)?|list|what do you have)\b", question, re.I)
    talks_about_fds = re.search(r"\b(?:FDs?|fixed[- ]deposits?)\b", question, re.I)
    named_fd = re.search(r"(?<![\w-])FD-[A-Z][A-Z0-9-]*\b", question, re.I)
    names_products = re.search(r"\b(?:products?|catalog|offer(?:s|ed)?)\b", question, re.I)
    names_cases = re.search(r"\b(?:certificates?|cases?|samples?)\b", question, re.I)
    bare_plural = question.strip().rstrip("?!").casefold() in {"fds", "fixed deposits"}
    if bare_plural or (
        asks_catalog and (talks_about_fds or names_products or names_cases)
        and not named_fd and not re.search(r"\b\d{4}\b", question)
    ):
        if names_products and not names_cases:
            return list_deposit_products()
        return list_deposit_certificates()

    rule_answer = await direct_product_rule_answer(question)
    if rule_answer is not None:
        return rule_answer

    logging.getLogger("iat-agent").setLevel(logging.WARNING)
    config = ConfigCrate(**yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8-sig")))
    agent = await IATAgentPipeline.instantiate(config)
    result = await agent.lowcode_pipeline_async(
        pipeline_input=InputCrate(
            pipeline_placeholders={"messages": [HumanMessage(content=question)]},
        ),
        predefined_runtime_graph_label="deposit_graph",
        framework_config={"recursion_limit": 8},
    )
    reports = [
        message.content
        for message in result.output["messages"]
        if isinstance(message, ToolMessage)
        and message.name in {
            "reconcile_deposit", "lookup_product_rule", "list_deposit_products", "list_deposit_certificates"
        }
        and message.status == "success"
        and isinstance(message.content, str)
        and message.content.strip()
    ]
    if reports:
        return "\n\n".join(dict.fromkeys(reports))

    messages = result.output["messages"]
    if not named_fd and messages and isinstance(messages[-1], AIMessage):
        answer = messages[-1]
        if (
            isinstance(answer.content, str)
            and not answer.tool_calls
            and not answer.invalid_tool_calls
            and answer.response_metadata.get("finish_reason", "stop") == "stop"
        ):
            content = answer.content.rsplit("</think>", 1)[-1].strip()
            if content and "<think>" not in content:
                return content

    return (
        "Review required. The assistant couldn't verify an answer to that question. "
        "Try a general FD question or provide the specific detail you want checked."
    )


def main():
    parser = argparse.ArgumentParser(description="Ask the fixed-deposit agent about a certificate or a product rule.")
    parser.add_argument("question", help="A question about fixed deposits, a product rule, or a certificate.")
    args = parser.parse_args()
    try:
        print(asyncio.run(ask_deposit_agent(args.question)))
    except RuntimeError as error:
        parser.exit(1, f"Review required. {error}\n")


if __name__ == "__main__":
    main()
