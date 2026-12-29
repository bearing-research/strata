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
