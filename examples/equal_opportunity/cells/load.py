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
