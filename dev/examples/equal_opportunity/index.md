# Equality of Opportunity, rebuilt

The credit score study in *Equality of Opportunity in Supervised Learning* (Hardt, Price
and Srebro, NeurIPS 2016,
[arXiv:1610.02413](https://arxiv.org/abs/1610.02413)), the paper that won the NeurIPS Test
of Time award in December 2026, rebuilt from the Federal Reserve's own tables and checked
against the paper's numbers.

The first run downloads about 2.5 MB from federalreserve.gov and takes a few seconds.

---

Moritz Hardt, Eric Price and Nathan Srebro, NeurIPS 2016
([paper](https://arxiv.org/abs/1610.02413)). It won the NeurIPS Test of Time award in
December 2026.

The paper asks what it costs a lender to be fair, and gives two definitions people still
use. **Equal opportunity**: of the people who would repay, the same share gets the loan in
every group. **Equalized odds**: the same is also true of the people who would not repay.
It tries both on credit scores, and reports the profit each rule keeps.

This notebook rebuilds that credit score study from the tables the Federal Reserve
published, checks the paper's numbers, and then asks two things the paper does not.

**What came out**

- The four profit figures come out within 0.7 of a point of the paper's, and the eight
  statements checked here hold.
- The paper gives its sample as 301,536 people. The curves it uses describe the 174,047 of
  them with a score, an outcome and a known race. Counting everyone instead moves the
  largest cost by about 3 points.
- The cost depends on how people are grouped. When race is inferred from the neighborhood
  instead of Social Security records, equal opportunity costs 1.9% of profit rather than
  7.1%, and equalized odds, not demographic parity, becomes the dearest rule.

Press **Run All**. The first run downloads about 2.5 MB.

## Read the Federal Reserve's tables { .nb-cell }

```python
# @name Read the Federal Reserve's tables
# @fetch below https://www.federalreserve.gov/boarddocs/RptCongress/creditscore/figtables3.htm
# @fetch default https://www.federalreserve.gov/boarddocs/RptCongress/creditscore/figtables6.htm
# @fetch counts https://www.federalreserve.gov/boarddocs/RptCongress/creditscore/datamodel_tables.htm
import pandas as pd

# The first six tables of each page are the TransRisk score's, one per way to split people.
SPLITS = ["race", "race by neighborhood", "sex", "age", "marital status", "neighborhood income"]
# Where table 9 counts the same groups, in the same order.
COUNT_ROWS = {
    "race": slice(1, 5),
    "race by neighborhood": slice(8, 12),
    "sex": slice(17, 19),
    "age": slice(27, 32),
    "marital status": slice(21, 25),
    "neighborhood income": slice(35, 39),
}

below_tables = pd.read_html(below, index_col=0)[:6]
default_tables = pd.read_html(default, index_col=0)[:6]
table_9 = pd.read_html(counts)[2]

score_parts, people_parts = [], []
for split, cumulative, bad in zip(SPLITS, below_tables, default_tables, strict=True):
    groups = ["White" if name.startswith("Non-") else name for name in cumulative.columns]
    cumulative.columns = bad.columns = groups
    long = pd.DataFrame({"below_pct": cumulative.stack(), "default_pct": bad.stack()})
    score_parts.append(long.rename_axis(["score", "group"]).reset_index().assign(split=split))

    rows = table_9.iloc[COUNT_ROWS[split]]
    everyone, with_score, with_outcome = (rows.iloc[:, i].astype(int) for i in (1, 4, 8))
    people_parts.append(
        pd.DataFrame(
            {
                "split": split,
                "group": groups,
                "everyone": everyone.to_numpy(),
                "with_score": with_score.to_numpy(),
                "with_outcome": with_outcome.to_numpy(),
            }
        )
    )

scores = pd.concat(score_parts, ignore_index=True)[
    ["split", "group", "score", "below_pct", "default_pct"]
]
people = pd.concat(people_parts, ignore_index=True)
people
```

**Output**

| split | group | everyone | with_score | with_outcome |
| --- | --- | --- | --- | --- |
| race | White | 162932 | 148568 | 133165 |
| race | Black | 25937 | 21368 | 18274 |
| race | Hispanic | 19446 | 16950 | 14702 |
| race | Asian | 9675 | 8820 | 7906 |
| race by neighborhood | White | 218053 | 174087 | 151230 |
| race by neighborhood | Black | 35151 | 23946 | 20105 |
| race by neighborhood | Hispanic | 34222 | 23632 | 19910 |
| race by neighborhood | Asian | 11670 | 9016 | 7685 |

*…showing 8 of 23 rows*

## The rules

A lender makes money on a loan if at least 82% of people like the borrower repay, the
paper's figure for a common cutoff of 620. Each rule picks the cutoffs that earn the most:

- **Max profit**: any cutoff for each group.
- **Single cutoff**: one for everybody. The paper calls it race blind.
- **Equal opportunity**: the same share of repayers approved in every group.
- **Equalized odds**: the same share of repayers, and of defaulters. Between two cutoffs, a
  coin flip decides.
- **Demographic parity**: the same share of each group approved.

## Five ways to lend { .nb-cell }

```python
# @name Five ways to lend
# The paper's section 4 on tables instead of people: a rule is a cutoff per group, or,
# for equalized odds, a coin flip between two.
import numpy as np
import pandas as pd

RULES = ["Max profit", "Single cutoff", "Equal opportunity", "Equalized odds", "Demographic parity"]
STEPS = 20001


def curves(cumulative, bad, break_even):
    """What lending above each cutoff gives, per group, as shares of that group.

    Row k lends to every score from the k-th up; the last row lends to nobody.
    """
    share = cumulative.diff().fillna(cumulative.iloc[:1]) / 100
    top = pd.DataFrame(0.0, index=[share.index[-1] + 0.5], columns=share.columns)

    def above(people):
        return pd.concat([people[::-1].cumsum()[::-1], top])

    repaid, defaulted = above(share * (1 - bad / 100)), above(share * bad / 100)
    return {
        "approved": repaid + defaulted,
        "good_approved": repaid / repaid.iloc[0],
        "bad_approved": defaulted / defaulted.iloc[0],
        # A repaid loan earns 1 - break_even, a default loses break_even.
        "profit": (1 - break_even) * repaid - break_even * defaulted,
    }


def read_at(x, y, value):
    """Curve *y* where curve *x*, which falls as the cutoff rises, equals *value*."""
    return np.interp(value, x.to_numpy()[::-1], np.asarray(y)[::-1])


def two_cutoffs(good, bad, approved, point):
    """The pair of cutoffs a coin flip mixes to reach *point*, with the fewest people between.

    *point* is (bad approved, good approved), under the group's curve.
    """
    dx, dy = bad.to_numpy() - point[0], good.to_numpy() - point[1]
    cutoff, people = good.index.to_numpy(), approved.to_numpy()
    pairs = []
    for low in np.flatnonzero((dx >= 0) & (dy >= 0)):
        # The line from the low cutoff through the point meets the curve again at the high one.
        beyond = np.flatnonzero((dx <= 0) & (dy <= 0) & (dx[low] * dy <= dy[low] * dx))
        if len(beyond):
            high = beyond[0]
            pairs.append((people[low] - people[high], cutoff[low], cutoff[high]))
    return min(pairs)[1:]


def lend(cumulative, bad, people, break_even=0.82):
    """Each rule's most profitable version: one row per rule and group."""
    c = curves(cumulative, bad, break_even)
    weight = people / people.sum()
    grid = np.linspace(0, 1, STEPS)
    rows = []

    def add(rule, group, cutoff, approved, good, bad_, profit):
        rows.append((rule, group, cutoff, approved, good, bad_, profit))

    def by_cutoff(rule, cutoffs):
        for group, cutoff in cutoffs.items():
            at = [np.interp(cutoff, c[k].index, c[k][group]) for k in c]
            add(rule, group, cutoff, *at)

    by_cutoff("Max profit", c["profit"].idxmax())
    single = (c["profit"] * weight).sum(axis=1).idxmax()
    by_cutoff("Single cutoff", dict.fromkeys(weight.index, single))

    for rule, equal in [("Equal opportunity", "good_approved"), ("Demographic parity", "approved")]:
        profit = sum(weight[g] * read_at(c[equal][g], c["profit"][g], grid) for g in weight.index)
        level = grid[profit.argmax()]
        by_cutoff(
            rule, {g: read_at(c[equal][g], c[equal].index, level) for g in weight.index}
        )

    # Every group must sit at one point under all the curves: the lowest curve bounds it.
    good = np.min(
        [read_at(c["bad_approved"][g], c["good_approved"][g], grid) for g in weight.index], axis=0
    )
    repay = 1 - (cumulative.diff().fillna(cumulative.iloc[:1]) * bad / 1e4).sum()
    pool = (weight * repay).sum()
    best = ((1 - break_even) * good * pool - break_even * grid * (1 - pool)).argmax()
    x, y = grid[best], good[best]
    for g in weight.index:
        profit = (1 - break_even) * y * repay[g] - break_even * x * (1 - repay[g])
        add("Equalized odds", g, np.nan, y * repay[g] + x * (1 - repay[g]), y, x, profit)

    result = pd.DataFrame(
        rows,
        columns=["rule", "group", "cutoff", "approved", "good_approved", "bad_approved", "profit"],
    )
    return result.sort_values("rule", key=lambda r: r.map(RULES.index), kind="stable", ignore_index=True)


def share_of_max(result, people):
    """Each rule's profit over all groups, as a percent of the most any rule can make."""
    total = (result["profit"] * result["group"].map(people)).groupby(result["rule"]).sum()
    return (100 * total / total["Max profit"]).reindex(RULES)
```

## The paper's figures

"Repay" here means what the report measured: no debt 90 days late, on any account, over
the next 18 to 24 months.

The table compares the share of the greatest possible profit that each rule keeps with
section 7 of the paper. The small gaps are expected: the paper does not say how it
weighted the groups or read between the tables' rows.

## The paper's four numbers { .nb-cell }

```python
# @name The paper's four numbers
BREAK_EVEN = 0.82  # the paper's: lend where at least 82% repay


def split_tables(split):
    """One split's two curves, score by group, and how many people each group has."""
    rows = scores[scores["split"] == split]
    size = people[people["split"] == split].set_index("group")
    below_pct, default_pct = (
        rows.pivot(index="score", columns="group", values=column)[size.index]
        for column in ("below_pct", "default_pct")
    )
    return below_pct, default_pct, size


race_below, race_default, race_people = split_tables("race")
race_rules = lend(race_below, race_default, race_people["with_outcome"], BREAK_EVEN)
here = share_of_max(race_rules, race_people["with_outcome"])

PAPER = {
    "Single cutoff": 99.3,
    "Equal opportunity": 92.8,
    "Equalized odds": 80.2,
    "Demographic parity": 69.8,
}
headline = pd.DataFrame({"paper_pct": PAPER, "here_pct": here[list(PAPER)].round(2)})
headline["difference"] = (headline["here_pct"] - headline["paper_pct"]).round(2)
headline = headline.rename_axis("rule").reset_index()
headline
```

**Output**

| rule | paper_pct | here_pct | difference |
| --- | --- | --- | --- |
| Single cutoff | 99.3 | 99.35 | 0.05 |
| Equal opportunity | 92.8 | 92.9 | 0.1 |
| Equalized odds | 80.2 | 80.42 | 0.22 |
| Demographic parity | 69.8 | 70.47 | 0.67 |

## Of the people who would repay, who gets the loan? { .nb-cell }

```python
# @name Of the people who would repay, who gets the loan?
approved_repayers = (
    (100 * race_rules.pivot(index="rule", columns="group", values="good_approved"))
    .loc[RULES, race_people.index]
    .round(1)
    .reset_index()
)
approved_repayers
```

**Output**

| rule | White | Black | Hispanic | Asian |
| --- | --- | --- | --- | --- |
| Max profit | 82.4 | 42.9 | 58.1 | 85 |
| Single cutoff | 81.4 | 55.1 | 65.7 | 81.6 |
| Equal opportunity | 76.3 | 76.3 | 76.3 | 76.3 |
| Equalized odds | 72 | 72 | 72 | 72 |
| Demographic parity | 67.2 | 90.4 | 79.6 | 62.9 |

## The cutoffs { .nb-cell }

```python
# @name The cutoffs
race_curves = curves(race_below, race_default, BREAK_EVEN)
odds = race_rules[race_rules["rule"] == "Equalized odds"].iloc[0]
odds_point = (odds["bad_approved"], odds["good_approved"])

cutoffs = race_rules.pivot(index="rule", columns="group", values="cutoff").loc[
    [rule for rule in RULES if rule != "Equalized odds"], race_people.index
]
pairs = {
    group: two_cutoffs(
        race_curves["good_approved"][group],
        race_curves["bad_approved"][group],
        race_curves["approved"][group],
        odds_point,
    )
    for group in race_people.index
}
cutoffs.loc["Equalized odds, never below"] = {g: low for g, (low, high) in pairs.items()}
cutoffs.loc["Equalized odds, always above"] = {g: high for g, (low, high) in pairs.items()}
cutoffs = cutoffs.round(1).reset_index()
cutoffs
```

**Output**

| rule | White | Black | Hispanic | Asian |
| --- | --- | --- | --- | --- |
| Max profit | 40 | 48 | 45.5 | 38 |
| Single cutoff | 41 | 41 | 41 | 41 |
| Equal opportunity | 45.5 | 29.1 | 34.4 | 45.3 |
| Demographic parity | 53 | 18.6 | 32.2 | 54.2 |
| Equalized odds, never below | 27.5 | 23.5 | 37 | 46.5 |
| Equalized odds, always above | 58 | 37.5 | 37.5 | 50 |

## Figure 11, redrawn { .nb-cell }

```python
# @name Figure 11, redrawn
import matplotlib.pyplot as plt

plt.style.use("strata")

sweep = pd.DataFrame(
    {
        percent: share_of_max(
            lend(race_below, race_default, race_people["with_outcome"], percent / 100),
            race_people["with_outcome"],
        )
        for percent in range(1, 100)
    }
).T


def draw_figure_11(repayers, sweep, paper):
    fig, (left, right) = plt.subplots(1, 2, figsize=(11, 4.2))
    groups = [column for column in repayers.columns if column != "rule"]
    width = 0.8 / len(groups)
    for i, group in enumerate(groups):
        left.bar(np.arange(len(repayers)) + (i - 1.5) * width, repayers[group], width, label=group)
    left.set_xticks(range(len(repayers)), [rule.replace(" ", "\n") for rule in repayers["rule"]])
    left.set_ylim(0, 100)
    left.set_title("People who would repay: % who get the loan", pad=26)
    left.legend(ncols=4, loc="lower left", bbox_to_anchor=(0, 1))

    for i, rule in enumerate(paper):
        right.plot(sweep.index, sweep[rule], color=f"C{i}", label=rule)
        right.plot(100 * BREAK_EVEN, paper[rule], "o", color=f"C{i}")
    right.set_ylim(0, 102)
    right.set_xlabel("repayment rate at which a loan breaks even, %")
    right.set_title("Profit, % of the most possible (dots: the paper)", pad=26)
    right.legend(loc="lower left")
    fig.tight_layout()
    return fig


draw_figure_11(approved_repayers, sweep, PAPER)
```

![cell output](https://bearingresearch.com/strata/dev/assets/examples/runs/equal_opportunity-1.webp)

## The paper's sentences

Eight statements from section 7. Each mark is the result of a comparison in the cell below,
so change a number upstream and the marks follow.

Not checked: that a score of 620 means 82% repay. The published tables put scores on a
scale of 0 to 100, and do not say where 620 falls.

## What the paper says, checked { .nb-cell }

```python
# @name What the paper says, checked
cost = 100 - here
repayers = approved_repayers.set_index("rule")
defaulters = race_rules.pivot(index="rule", columns="group", values="bad_approved")
at = cutoffs.set_index("rule")
minorities = ["Black", "Hispanic", "Asian"]
# The area under each group's curve in the paper's Figure 10: how well the score sorts it.
sorting = {
    g: -np.trapezoid(race_curves["good_approved"][g], race_curves["bad_approved"][g])
    for g in race_people.index
}


def between(rule_cutoff, group):
    low, high = sorted([at[group]["Max profit"], at[group]["Demographic parity"]])
    return low <= rule_cutoff <= high


CHECKS = [
    (
        "Equal opportunity costs less than a quarter of what demographic parity costs",
        f"{cost['Equal opportunity'] / cost['Demographic parity']:.0%} of it",
        cost["Equal opportunity"] < cost["Demographic parity"] / 4,
    ),
    (
        "Equalized odds costs over twice as much as equal opportunity",
        f"{cost['Equalized odds'] / cost['Equal opportunity']:.1f} times",
        cost["Equalized odds"] > 2 * cost["Equal opportunity"],
    ),
    (
        "Under max profit and a single cutoff, Black repayers have a harder time than others",
        f"{repayers['Black']['Max profit']:.0f}% and {repayers['Black']['Single cutoff']:.0f}% "
        "approved, the lowest of the four",
        all(repayers.loc[r].idxmin() == "Black" for r in ("Max profit", "Single cutoff")),
    ),
    (
        "Under demographic parity it is the other way around",
        f"{repayers['Black']['Demographic parity']:.0f}% approved, the highest of the four",
        repayers.loc["Demographic parity"].idxmax() == "Black",
    ),
    (
        "The score sorts white borrowers best, even against Asian borrowers",
        ", ".join(f"{group} {area:.3f}" for group, area in sorting.items()),
        max(sorting, key=sorting.get) == "White",
    ),
    (
        "In every group the equal opportunity cutoff is between max profit's and parity's",
        "all four" if all(between(at[g]["Equal opportunity"], g) for g in at) else "not all",
        all(between(at[g]["Equal opportunity"], g) for g in at),
    ),
    (
        "Equal opportunity makes loans easier to get for minority borrowers who will default",
        f"{min(defaulters.loc['Equal opportunity', minorities]):.1%} or more approved, "
        f"white {defaulters['White']['Equal opportunity']:.1%}",
        min(defaulters.loc["Equal opportunity", minorities])
        > defaulters["White"]["Equal opportunity"],
    ),
    (
        "Equalized odds makes it slightly harder for repayers of every group",
        f"{repayers['White']['Equalized odds']}% approved, "
        f"against {repayers['White']['Equal opportunity']}%",
        repayers["White"]["Equalized odds"] < repayers["White"]["Equal opportunity"],
    ),
]
claims = pd.DataFrame(CHECKS, columns=["the paper says", "here", "holds"])
claims
```

**Output**

| the paper says | here | holds |
| --- | --- | --- |
| Equal opportunity costs less than a quarter of what demographic parity costs | 24% of it | True |
| Equalized odds costs over twice as much as equal opportunity | 2.8 times | True |
| Under max profit and a single cutoff, Black repayers have a harder time than others | 43% and 55% approved, the lowest of the four | True |
| Under demographic parity it is the other way around | 90% approved, the highest of the four | True |
| The score sorts white borrowers best, even against Asian borrowers | White 0.925, Black 0.898, Hispanic 0.894, Asian 0.899 | True |
| In every group the equal opportunity cutoff is between max profit's and parity's | all four | True |
| Equal opportunity makes loans easier to get for minority borrowers who will default | 11.6% or more approved, white 8.7% | True |
| Equalized odds makes it slightly harder for repayers of every group | 72.0% approved, against 76.3% | True |

## Which people count?

The groups are combined by size, and the report's table 9 gives three sizes: everyone in
the sample, people with a score, and people with a score and a known outcome. The curves
describe the last. The order of the rules is the same with all three.

## Which people count? { .nb-cell }

```python
# @name Which people count?
by_count = pd.DataFrame(
    {
        count: share_of_max(
            lend(race_below, race_default, race_people[count], BREAK_EVEN), race_people[count]
        )
        for count in ("with_outcome", "with_score", "everyone")
    }
).loc[list(PAPER)]
by_count.insert(0, "paper", PAPER)
by_count = by_count.round(1).reset_index()
by_count
```

**Output**

| rule | paper | with_outcome | with_score | everyone |
| --- | --- | --- | --- | --- |
| Single cutoff | 99.3 | 99.4 | 99.3 | 99.3 |
| Equal opportunity | 92.8 | 92.9 | 92.7 | 92.2 |
| Equalized odds | 80.2 | 80.4 | 80.2 | 79.8 |
| Demographic parity | 69.8 | 70.5 | 69.6 | 67.7 |

## Other groups

The report publishes the same two curves for people split in five other ways, which the
paper does not use. The rules are the same; only the groups change.

Two rows are both about race. **race** comes from Social Security records. **race by
neighborhood** is estimated from where a person lives, a common stand-in when race cannot
be asked. An estimate mixes the groups and brings their curves closer together, the likely
reason every rule looks cheaper with it. The two rows do not cover quite the same people:
records leave race unknown for 26,024 of the 200,437 with a score and an outcome.

## The same rules on other groups { .nb-cell }

```python
# @name The same rules on other groups
split_costs = []
for split in people["split"].unique():
    split_below, split_default, split_people = split_tables(split)
    size = split_people["with_outcome"]
    split_costs.append(
        (100 - share_of_max(lend(split_below, split_default, size, BREAK_EVEN), size)).rename(split)
    )
split_costs = pd.DataFrame(split_costs)[list(PAPER)].round(2).rename_axis("groups").reset_index()
split_costs
```

**Output**

| groups | Single cutoff | Equal opportunity | Equalized odds | Demographic parity |
| --- | --- | --- | --- | --- |
| race | 0.65 | 7.1 | 19.58 | 29.53 |
| race by neighborhood | 0.23 | 1.86 | 9.82 | 8.64 |
| sex | 0.01 | 0.05 | 1.9 | 0.05 |
| age | 0.07 | 4.39 | 12.61 | 14.29 |
| marital status | 0.21 | 2.38 | 6.12 | 8.38 |
| neighborhood income | 0.45 | 3.14 | 6.77 | 12.03 |

## What each rule costs, by how people are grouped { .nb-cell }

```python
# @name What each rule costs, by how people are grouped
def draw_costs(costs):
    rules = ["Equal opportunity", "Equalized odds", "Demographic parity"]
    fig, ax = plt.subplots(figsize=(9, 4.2))
    rows = np.arange(len(costs))
    for i, rule in enumerate(rules):
        ax.barh(rows + (i - 1) * 0.26, costs[rule], 0.26, label=rule, color=f"C{i + 1}")
    ax.set_yticks(rows, costs["groups"])
    ax.invert_yaxis()
    ax.set_title("Profit given up, % of the most possible")
    ax.legend(loc="lower right")
    fig.tight_layout()
    return fig


draw_costs(split_costs)
```

![cell output](https://bearingresearch.com/strata/dev/assets/examples/runs/equal_opportunity-2.webp)

## Use it

- **Your own scores.** `lend` takes three tables: the percent of each group at or below
  each score, the percent of them who default, and the size of each group. Replace what
  `split_tables` returns.
- **Another lender.** Change `BREAK_EVEN` and everything after it runs again; the Federal
  Reserve's pages are not downloaded again.
- **Cite the paper** for the ideas: Hardt, Price and Srebro, *Equality of Opportunity in
  Supervised Learning*, NeurIPS 2016. Cite this notebook for the check.

*Data: Board of Governors of the Federal Reserve System, Report to the Congress on Credit
Scoring and Its Effects on the Availability and Affordability of Credit, August 2007,
tables for figures 3.A and 6.A and table 9. The scores are from 2003. The groups differ in
how often they default in this data; the data does not say why.*

---

## About this example

### What came out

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

### What it shows

- **`# @fetch`.** The data comes from three pages of a 2007 report to Congress. Each
  stored result records the address and digest of the bytes it was built from.
- **A cell of functions.** `lending.py` holds the paper's method, and every later cell
  calls it.
- **Caching.** Change `BREAK_EVEN` and the rules run again; the tables are not downloaded
  again.

### Data

Board of Governors of the Federal Reserve System, *Report to the Congress on Credit
Scoring and Its Effects on the Availability and Affordability of Credit*, August 2007:
<https://www.federalreserve.gov/boarddocs/rptcongress/creditscore/>. The scores are
TransUnion TransRisk scores from 2003, on a scale of 0 to 100.
