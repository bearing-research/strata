# @name Does the best model stay the best on other splits?
by_split = runs[(runs["split"] == "random") & (runs["seed"] < RUNS)].pivot(
    index=["dataset", "seed"], columns="model", values="accuracy"
)
# Every model gets the same splits, so what a split does to all of them drops out.
ahead = -by_split.drop(columns=GCN).sub(by_split[GCN], axis=0)
leads = pd.concat(
    {
        "ahead_by": ahead.groupby("dataset").mean().round(1).stack(),
        "give_or_take": (2 * ahead.groupby("dataset").sem()).round(1).stack(),
        "splits_won": (ahead > 0).groupby("dataset").sum().stack(),
    },
    axis=1,
).reset_index()
leads
