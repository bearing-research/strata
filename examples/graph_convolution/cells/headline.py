# @name Table 2: the model's scores
PAPER_TABLE_2 = pd.DataFrame(
    {
        "paper": {"Citeseer": 70.3, "Cora": 81.5, "Pubmed": 79.0},
        "paper_random": {"Citeseer": 67.9, "Cora": 80.1, "Pubmed": 78.9},
        "paper_give_or_take": {"Citeseer": 0.5, "Cora": 0.5, "Pubmed": 0.7},
        # The best of the six methods the paper compares with.
        "best_before": {"Citeseer": 69.1, "Cora": 75.7, "Pubmed": 77.2},
    }
)
gcn_runs = runs[runs["model"] == GCN].set_index("dataset")
same_split, any_split = (
    gcn_runs.loc[gcn_runs["split"] == split, "accuracy"] for split in ("the paper's", "random")
)
here = same_split.groupby("dataset").mean()
headline = PAPER_TABLE_2.assign(
    here=here,
    here_random=any_split.groupby("dataset").mean(),
    here_give_or_take=any_split.groupby("dataset").sem(),
    lowest_random=any_split.groupby("dataset").min(),
    highest_random=any_split.groupby("dataset").max(),
    random_below_here_pct=100
    * (any_split < here.reindex(any_split.index)).groupby("dataset").mean(),
)[
    [
        "best_before",
        "paper",
        "here",
        "paper_random",
        "paper_give_or_take",
        "here_random",
        "here_give_or_take",
        "lowest_random",
        "highest_random",
        "random_below_here_pct",
    ]
].round(1)
headline = headline.rename_axis("dataset").reset_index()
headline
