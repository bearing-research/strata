# @name Which people count?
by_count = pd.DataFrame(
    {
        count: share_of_max(
            lend(race_below, race_default, race_people[count], BREAK_EVEN), race_people[count]
        )
        for count in ("with_outcome", "with_score", "everyone")
    }
).loc[list(PAPER)]
by_count.insert(0, "paper", PAPER)
by_count = by_count.round(1).reset_index()
by_count
