# Company-Identity Testing — the self-iteration loop

How to verify, and iterate on, the **company-identity guard** in
`pipeline/enrichment.py` — the guard that stops the enrichment waterfall from
attaching a *different* company's data to a lead.

Run 65 exposed the bug: "Orange County Winwater Works" was enriched as its
parent brand "Winsupply" (~9,500 employees), "Catalina Material Handling" as an
unrelated "Material Handling Inc.", "The Vellano Companies" as the municipal
"City of Chino Hills". The rows looked polished, so the error was invisible
without an identity check.

## Goal

Every `wrong_company_case` lead rejects the wrong-company data; every
`correct_control` lead keeps its correct enrichment. The benchmark exits 0
**only** when all five hold and the replay had no cassette misses.

## How it works

`scripts/company_identity_benchmark.py` runs the real `enrich_lead` waterfall
in memory (no DB, no Notion writes) under the record/replay cassette harness
(`tests/replay/cassette.py`), then scores each lead against the manifest
`tests/fixtures/wrong_company_expected.json`.

- **record mode** — calls the live paid provider APIs once and stores every
  response in `tests/replay/cassettes/<lead>.json`.
- **replay mode** — serves the recorded responses; **free, deterministic,
  repeatable**. No network, no spend.

The key structural fact: the cassette wraps each provider call *below* the
company-identity guard. So on every replay the guard logic re-runs fresh
against the recorded provider data — which is what makes free iteration on the
guard possible. (The `google_place_id` the harness assigns is label-independent,
so a cassette recorded under one `--label` replays under any other.)

## One-time setup (paid — needs approval)

```bash
set -a; source .env; set +a
venv/bin/python scripts/company_identity_benchmark.py \
  --csv tests/fixtures/wrong_company_regression.csv \
  --manifest tests/fixtures/wrong_company_expected.json \
  --mode record --label company-identity-baseline
```

This records `tests/replay/cassettes/*.json` (one file per lead). It is the
only paid step — everything below is free.

## The loop (free, deterministic, repeatable)

1. **Know the goal.** Read `tests/fixtures/wrong_company_expected.json` (each
   lead's `expectation`, `forbidden_enrichment`, `must_not_lose`) and the
   latest benchmark JSON's `summary` and per-lead `why`.

2. **One change.** Edit a single guard in `pipeline/enrichment.py`
   (`_company_identity_ok` / `_website_belongs_to_company` /
   `_distinctive_tokens`, or one of the step-level gates).

3. **Test:**
   ```bash
   venv/bin/python scripts/company_identity_benchmark.py \
     --csv tests/fixtures/wrong_company_regression.csv \
     --manifest tests/fixtures/wrong_company_expected.json \
     --mode replay --label company-identity-iter

   venv/bin/python -m pytest tests/test_enrichment_stages.py \
     tests/test_apollo_extraction.py tests/test_hunter_extraction.py \
     tests/test_domain_recovery.py tests/test_orthogonal.py -q
   ```

4. **See results.** Read the benchmark JSON (path printed by the script, or
   `docs/superpowers/plans/benchmarks/latest-company-identity-iter.json`):
   `summary`, each lead's `verdict`, `why`, `fields[].coherent`,
   `company_match`, `forbidden_hits`, and `cassette_misses`.

5. **Understand why.** `why` names the provider/step. Cross-check the lead's
   `company_match` diagnostics (`returned_company`, `returned_domain`,
   `token_overlap`, `domain_match`). A regressed control means the guard is
   too aggressive — loosen the threshold, **never special-case a company**.

6. **Iterate or stop:**
   - **STOP (success)** — all 3 cases PASS, both controls PASS, focused tests
     green, no `cassette_misses`, exit 0.
   - **ITERATE** — apply the next single guard change.
   - **STOP (architecture)** — 3 distinct fixes attempted without convergence
     → escalate rather than keep patching.

## Re-record

Re-record (one paid pass — needs approval) when the benchmark reports
`cassette_misses`. A guard that drops a field can change which downstream
provider call fires, and that call's request payload then no longer matches a
recorded cassette key. `tests/replay/cassette.py` returns an empty result for
an unmatched call and lists it in `cassette_misses`, so a stale cassette is
always visible — it never silently passes.

## No per-company logic

The guard in `pipeline/enrichment.py` matches on word *classes* — generic
industry words (`material`, `handling`, `supply`, `industries`, …) stripped so
the match lands on the distinctive proper-noun head. It never references a
specific company name. Real company names live only in `tests/fixtures/`,
which is a test artifact.
