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
