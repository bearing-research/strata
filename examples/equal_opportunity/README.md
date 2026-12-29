# Equality of Opportunity, rebuilt

The credit score study in *Equality of Opportunity in Supervised Learning* (Hardt, Price
and Srebro, NeurIPS 2016,
[arXiv:1610.02413](https://arxiv.org/abs/1610.02413)), the paper that won the NeurIPS Test
of Time award in December 2026, rebuilt from the Federal Reserve's own tables and checked
against the paper's numbers.

The first run downloads about 2.5 MB from federalreserve.gov and takes a few seconds.

## What came out

| Share of the greatest possible profit | Paper | Here |
|---|---|---|
| Single cutoff (race blind) | 99.3% | 99.35% |
| Equal opportunity | 92.8% | 92.90% |
| Equalized odds | 80.2% | 80.42% |
| Demographic parity | 69.8% | 70.47% |

Eight statements from the paper's section 7 are computed too, and all eight hold. Two
things the paper does not cover:

- **Which people count.** The paper gives its sample as 301,536 people. The published
  curves describe the 174,047 with a score, an outcome and a known race. The order of the
  rules is the same either way; demographic parity's cost moves by about 3 points.
- **How people are grouped.** The same report splits people by sex, age, marital status
  and neighborhood, and by race inferred from the neighborhood. With inferred race, equal
  opportunity costs 1.9% of profit instead of 7.1%, and equalized odds becomes the dearest
  rule.

## What it shows

- **`# @fetch`.** The data comes from three pages of a 2007 report to Congress. Each
  stored result records the address and digest of the bytes it was built from.
- **A cell of functions.** `lending.py` holds the paper's method, and every later cell
  calls it.
- **Caching.** Change `BREAK_EVEN` and the rules run again; the tables are not downloaded
  again.

## Data

Board of Governors of the Federal Reserve System, *Report to the Congress on Credit
Scoring and Its Effects on the Availability and Affordability of Credit*, August 2007:
<https://www.federalreserve.gov/boarddocs/rptcongress/creditscore/>. The scores are
TransUnion TransRisk scores from 2003, on a scale of 0 to 100.
