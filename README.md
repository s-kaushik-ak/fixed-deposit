# Fixed Deposit Reconciliation Assistant

A local Oracle IAT demo for bank employees who need to explain a fixed-deposit maturity payout. The assistant reads a fictional deposit certificate, retrieves the applicable product rule from Oracle, calculates expected maturity in Python, and compares the expected and recorded payouts. Its report cites the certificate and PDF rule and flags missing details or unexplained differences.

The browser also supports general fixed-deposit questions, a list of products in the fictional catalog, and direct questions about a certificate's principal or annual interest rate.

## Demo cases

| Certificate | Scenario | Expected result |
| --- | --- | --- |
| `FD-DEMO-001` | Matching payout | INR 10,824.32 gross less INR 24.32 in deductions gives INR 10,800.00. The recorded payout matches. |
| `FD-DEMO-002` | Unexplained shortfall | Expected net payout is INR 10,800.00. The recorded payout of INR 10,790.00 leaves INR 10.00 for review. |
| `FD-DEMO-003` | Missing deduction details | Gross maturity is INR 10,824.32. The report flags the missing deductions and leaves the expected net payout unresolved. |

All three certificates use the fictional **Regular Fixed Deposit** product (`FD-REGULAR`). The product rule is **`FD-RULES-2025`, page 1**.

## Prerequisites

- Python 3.12 and a virtual environment.
- Access to Oracle's internal Python package registry to install the IAT SDKs in [requirements.txt](requirements.txt).
- Oracle Database with vector support and a listener that has registered `FREEPDB1`. The scripts expect an `IT_SUPPORT_APP` user in that pluggable database, with permission and tablespace quota to create the assignment table.
- Ollama running locally on port `11434`, with `qwen3:4b` for the agent and `qwen3-embedding:0.6b` for ingestion and retrieval.

## First-time setup

Run the commands below in PowerShell from the **fixed-deposit** folder, with your Python environment active. If you already have a working environment from the IT Support project, you can reuse it.

### 1. Install dependencies and prepare Ollama

For a new Python environment:

```powershell
python -m pip install --index-url "https://artifactory.oci.oraclecorp.com/api/pypi/global-release-pypi/simple" -r .\requirements.txt
python -m pip check
```

Pull either Ollama model if it is missing:

```powershell
ollama pull qwen3:4b
ollama pull qwen3-embedding:0.6b
```

For a fresh Oracle installation, have a database administrator create or verify the `IT_SUPPORT_APP` user in `FREEPDB1`. Use an existing assignment account if it is already set up.

### 2. Set the Oracle connection

Set these variables in the PowerShell terminal where you will run ingestion, retrieval, and the web server. Enter the password at the prompt.

```powershell
$env:IAT_IT_USER = "IT_SUPPORT_APP"
$env:IAT_IT_DSN = "127.0.0.1:1521/FREEPDB1"
$securePassword = Read-Host "Oracle application password" -AsSecureString
$env:IAT_IT_PASSWORD = [System.Net.NetworkCredential]::new("", $securePassword).Password
Remove-Variable securePassword
```

The embedding adapter defaults to `http://localhost:11434`. If you run Ollama elsewhere, set `OLLAMA_URL` for embeddings and update the model endpoint in [deposit_agent_config.yaml](agent_pipeline/deposit_agent_config.yaml).

### 3. Create the table and ingest the PDF

```powershell
python create_ingestion_table.py
python -m ingestion_pipeline.run_ingestion
```

The table is `FD_PDF_RULE_EMBEDDINGS`. Successful ingestion prints `Database verification passed`. The supplied PDF and current chunking settings produce **8 chunks**, each with a **1,024-dimensional vector**. The chunk count depends on the PDF and the settings in [ingestion_config.yaml](ingestion_pipeline/ingestion_config.yaml).

The runner is for an initial load into an **empty index table**. If your table already contains the verified corpus, continue to retrieval. To test a revised corpus or chunking configuration, use a fresh table and configure table creation, ingestion, verification, and retrieval to use the same name.

### 4. Check retrieval and reconciliation

```powershell
python -m retrieval_pipeline.test_retrieval "How is interest compounded for FD-REGULAR opened on 2025-01-01?"
python -m agent_pipeline.run_deposit_case samples/FD-DEMO-002.json
python -m agent_pipeline.run_deposit_agent "Why did FD-DEMO-002 pay INR 10,790?"
```

Look for `Indexed from: pdf`, `FD-RULES-2025`, page 1, and the INR 10.00 shortfall in the case and agent reports.

## Run in the browser

```powershell
python -m uvicorn service_pipeline.app:app --host 127.0.0.1 --port 8001
```

Open [http://127.0.0.1:8001/ui/](http://127.0.0.1:8001/ui/). Enter a question. Include a sample certificate ID for a specific deposit, or ask what FDs are available to list the demo cases.

- What is a fixed deposit?
- What are the available FDs? Lists the sample deposit certificates.
- What FD products are available? Lists the approved product catalog.
- How is interest compounded for FD-REGULAR opened on 2025-01-01?
- What is the principal amount of FD-DEMO-003?
- What deductions are recorded for FD-DEMO-002?
- Why did FD-DEMO-002 pay INR 10,790 instead of INR 10,800?
- Reconcile FD-DEMO-003. What information is missing?

General questions can be asked without a certificate ID. Include the ID for a specific deposit. A product rule lookup uses the opening date supplied in the question, or the current effective rule if the date is omitted.

## How it works

| Location | Responsibility |
| --- | --- |
| [knowledge-base/](knowledge-base/) | Holds the original fictional product-rule PDF and [sources.json](knowledge-base/sources.json), its register of approved documents, checksums, product codes, effective dates, and retained pages. |
| [ingestion_pipeline/](ingestion_pipeline/) | Validates the registered PDF, extracts retained pages directly with `pdfplumber`, then uses the IAT Ingestion SDK to chunk, embed, and store them in Oracle. |
| [retrieval_pipeline/](retrieval_pipeline/) | Uses the IAT Retrieval SDK and Oracle vector search to find rule passages. The full-page helper reads the verified PDF for the original page text. |
| [samples/](samples/) | Holds the fictional JSON deposit certificates and recorded payouts. |
| [agent_pipeline/](agent_pipeline/) | Selects the applicable rule by product, currency, and date. The Python calculator uses decimal arithmetic to calculate the payout. The IAT agent answers general questions and calls the tools for catalog, rule, or certificate information. |
| [service_pipeline/](service_pipeline/) and [frontend/](frontend/) | The IAT Service SDK serves the browser and accepts questions at `POST /chat`. The page displays the answer, verified reconciliation figures, and a link to the cited PDF when available. |

## Adding a rule PDF

1. Put the text-based PDF in `knowledge-base/` and add a unique document ID in `sources.json`.
2. Record the product code, currency, effective dates, PDF filename, source reference, retained pages, and approval status. Use a nonoverlapping effective period for a new rule version of the same product and currency. `effective_to` is exclusive.
3. Set `file_hash` to the SHA-256 checksum of the final PDF. On Windows, use `Get-FileHash -Algorithm SHA256 -LiteralPath .\knowledge-base\your-rule.pdf`.
4. Check that the PDF follows the supplied rule layout for compounding and payout, then index the updated corpus in an empty assignment table. Rerun retrieval and the relevant demo cases.

The supplied calculator supports the rule's compound interest, half-up rounding, and recorded deductions. It flags cases that lack enough information to calculate or compare the payout.

## Troubleshooting

- **`FREEPDB1` is not registered.** Check `lsnrctl services` and confirm the local Oracle listener lists `FREEPDB1` as ready.
- **Missing Oracle environment variables.** Set them in the terminal that starts the command or Uvicorn.
- **Ollama connection or model error.** Confirm Ollama is running, then use `ollama list` to check the required models.
- **PDF checksum mismatch.** Compare the file with the approved rule. Update its register entry after reviewing and approving a changed PDF.
- **The browser is running an older version.** Restart Uvicorn after Python code changes and refresh the page.

This is a local training demo with fictional products and certificates. Use the sample data for demonstrations.

