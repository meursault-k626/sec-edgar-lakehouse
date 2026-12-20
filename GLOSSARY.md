# Glossary

Domain vocabulary for the SEC EDGAR lakehouse. Terms only — no implementation detail.

## Fact

One numeric value for one taxonomy tag over one period, as reported in one filing. Not a
statement line item: a single tag contributes several facts, one per period covered.

## Filing

One submission to SEC EDGAR, identified by its accession number. A filing reports many
facts. A company files repeatedly over time.

## Period

The span a fact measures. Two kinds, and they cannot share a rule:

- **Instant** — a point in time (balance-sheet items: assets, equity).
- **Flow** — a duration (income-statement items: revenue, net income).

The distinction drives FX: instants take spot rates, flows take average rates.

## Consolidated total

A fact reported for the whole reporting entity, as opposed to a segment or subsidiary
breakdown. The majority of reported facts are *not* consolidated totals; mixing the two
double-counts. Two independent axes make a fact non-consolidated — segment detail, and a
co-registrant filing inside a parent's submission. Both must be absent.

## Restatement

A company reporting a **different value for the same fact** — same company, same period,
same tag — in a later filing. Restatements are legitimate and expected; the history is
kept deliberately, not deduplicated away. A single fact has been observed with 16
versions.

## Revision

**Distinct from a restatement.** SEC republishing a quarterly archive file after it was
first posted — the *source file* changes, not the company's reported figure. Detected by
the archive's size and modification time, not by anything in the data.

A revision may or may not contain restatements; a restatement may arrive in a new quarter
with no revision. Conflating the two is the error this entry exists to prevent: a revision
is an *ingestion* concern, a restatement is a *domain* concern.

## Reporting currency

The currency a fact was filed in. Monetary facts are normalized to USD; per-share values
are **never** converted and stay in their filed currency. Share counts have no currency.
These three are separated by the taxonomy's declared datatype, because the unit string
alone cannot distinguish them — per-share values carry a bare currency code.

## Annual grain

One row per company per annual period. Requires an explicit annual-form restriction:
period-count alone does not imply an annual filing, because quarterly filings carry both
trailing-twelve-month and balance-sheet rows that pass a period-count filter.

## Conservation identity

The rule that every raw input row is accounted for after ingestion — either it landed in
the table or it landed in quarantine, with nothing dropped and nothing duplicated. The
proof that a parse lost no data.

## Quarantine

Rows rejected at parse time, retained in full with the reason for rejection, rather than
discarded. Makes the conservation identity checkable and malformed source data
diagnosable.
