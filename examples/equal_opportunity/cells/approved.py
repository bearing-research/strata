# @name Of the people who would repay, who gets the loan?
approved_repayers = (
    (100 * race_rules.pivot(index="rule", columns="group", values="good_approved"))
    .loc[RULES, race_people.index]
    .round(1)
    .reset_index()
)
approved_repayers
