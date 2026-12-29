# @name Is temperature scaling the best of them?
def error_gap(name, rival, picks):
    """ECE after *rival* less ECE after temperature scaling, on the same draws of images."""
    ours, theirs = fixed[name, "Temp. scaling"], fixed[name, rival]
    return np.array(
        [
            calibration_error(*(x[p] for x in theirs)) - calibration_error(*(x[p] for x in ours))
            for p in picks
        ]
    )


rng = np.random.default_rng(0)
contest = []
for name, parts in answers.items():
    n = len(parts["test"][1])
    picks = [rng.integers(0, n, n) for _ in range(200)]
    for rival in ("Hist. binning", "Isotonic", "BBQ", "Vector scaling", "Matrix scaling"):
        low, high = np.quantile(error_gap(name, rival, picks), [0.025, 0.975])
        outcome = "better" if low > 0 else "worse" if high < 0 else "too close to call"
        contest.append({"network": name, "against": rival, "temperature_scaling_is": outcome})
contest = pd.DataFrame(contest)
tally = contest.groupby("against", sort=False)["temperature_scaling_is"].value_counts()
tally = tally.unstack(fill_value=0).reindex(
    columns=["better", "too close to call", "worse"], fill_value=0
)
tally.rename_axis("temperature scaling against").reset_index()
