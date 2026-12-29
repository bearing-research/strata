# @name Figure 11, redrawn
import matplotlib.pyplot as plt

plt.style.use("strata")

sweep = pd.DataFrame(
    {
        percent: share_of_max(
            lend(race_below, race_default, race_people["with_outcome"], percent / 100),
            race_people["with_outcome"],
        )
        for percent in range(1, 100)
    }
).T


def draw_figure_11(repayers, sweep, paper):
    fig, (left, right) = plt.subplots(1, 2, figsize=(11, 4.2))
    groups = [column for column in repayers.columns if column != "rule"]
    width = 0.8 / len(groups)
    for i, group in enumerate(groups):
        left.bar(np.arange(len(repayers)) + (i - 1.5) * width, repayers[group], width, label=group)
    left.set_xticks(range(len(repayers)), [rule.replace(" ", "\n") for rule in repayers["rule"]])
    left.set_ylim(0, 100)
    left.set_title("People who would repay: % who get the loan", pad=26)
    left.legend(ncols=4, loc="lower left", bbox_to_anchor=(0, 1))

    for i, rule in enumerate(paper):
        right.plot(sweep.index, sweep[rule], color=f"C{i}", label=rule)
        right.plot(100 * BREAK_EVEN, paper[rule], "o", color=f"C{i}")
    right.set_ylim(0, 102)
    right.set_xlabel("repayment rate at which a loan breaks even, %")
    right.set_title("Profit, % of the most possible (dots: the paper)", pad=26)
    right.legend(loc="lower left")
    fig.tight_layout()
    return fig


draw_figure_11(approved_repayers, sweep, PAPER)
