# @name The same rules on other groups
split_costs = []
for split in people["split"].unique():
    split_below, split_default, split_people = split_tables(split)
    size = split_people["with_outcome"]
    split_costs.append(
        (100 - share_of_max(lend(split_below, split_default, size, BREAK_EVEN), size)).rename(split)
    )
split_costs = pd.DataFrame(split_costs)[list(PAPER)].round(2).rename_axis("groups").reset_index()
split_costs
