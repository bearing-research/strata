# @name What the paper says, checked
VERDICTS = {True: "holds", None: "in part", False: "does not hold"}


def verdict(marks):
    """One mark for each network, as one word."""
    return VERDICTS[True if all(marks) else None if any(marks) else False]


def each(values, digits=1):
    return ", ".join(f"{name} {value:,.{digits}f}" for name, value in values.items())


scores = headline.set_index("dataset")
error = np.hypot(scores["here_give_or_take"], scores["paper_give_or_take"])
lead = averages.loc[GCN] - averages.drop(index=GCN).max()
links_help = averages.loc[GCN] - averages.loc["Multi-layer perceptron"]
links = statistics.set_index("dataset")

claims = pd.DataFrame(
    [
        (
            "It gets 70.3% of Citeseer, 81.5% of Cora and 79.0% of Pubmed right",
            each(scores["here"]),
            verdict((scores["here"] - scores["paper"]).abs() < 1),
        ),
        (
            "On random splits it gets 67.9%, 80.1% and 78.9%",
            each(scores["here_random"]),
            verdict((scores["here_random"] - scores["paper_random"]).abs() < 2 * error),
        ),
        (
            "It beats the earlier methods by a significant margin",
            each(scores["here"] - scores["best_before"]) + " points ahead of the best of them",
            verdict(scores["here"] - scores["best_before"] > 1),
        ),
        (
            "The renormalization trick does best of the seven models",
            each(lead) + " points ahead of the next",
            # Half a point is what ten runs on one split can tell apart.
            verdict(lead > 0.5),
        ),
        (
            "Without the links, the same network does far worse",
            each(links_help) + " points",
            verdict(links_help > 5),
        ),
        (
            "The networks have 4,732, 5,429 and 44,338 links",
            each(links["links"], 0) + " once repeats and papers citing themselves are left out",
            verdict(
                [(links[c] == links["links_in_paper"]).all() for c in ("links", "links_listed")]
            ),
        ),
    ],
    columns=["the paper says", "here", "verdict"],
)
claims
