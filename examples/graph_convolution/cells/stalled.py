# @name Runs that gave up
stalled = (
    runs.assign(gave_up=runs["epochs"] < 20)
    .groupby("dataset")
    .agg(runs=("gave_up", "size"), gave_up=("gave_up", "sum"))
    .join(
        runs[runs["epochs"] < 20]
        .groupby("dataset")["accuracy"]
        .mean()
        .round(1)
        .rename("their_score")
    )
    .reset_index()
)
stalled
