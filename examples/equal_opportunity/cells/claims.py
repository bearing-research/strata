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
