# @name Five ways to lend
# The paper's section 4 on tables instead of people: a rule is a cutoff per group, or,
# for equalized odds, a coin flip between two.
import numpy as np
import pandas as pd

RULES = ["Max profit", "Single cutoff", "Equal opportunity", "Equalized odds", "Demographic parity"]
STEPS = 20001


def curves(cumulative, bad, break_even):
    """What lending above each cutoff gives, per group, as shares of that group.

    Row k lends to every score from the k-th up; the last row lends to nobody.
    """
    share = cumulative.diff().fillna(cumulative.iloc[:1]) / 100
    top = pd.DataFrame(0.0, index=[share.index[-1] + 0.5], columns=share.columns)

    def above(people):
        return pd.concat([people[::-1].cumsum()[::-1], top])

    repaid, defaulted = above(share * (1 - bad / 100)), above(share * bad / 100)
    return {
        "approved": repaid + defaulted,
        "good_approved": repaid / repaid.iloc[0],
        "bad_approved": defaulted / defaulted.iloc[0],
        # A repaid loan earns 1 - break_even, a default loses break_even.
        "profit": (1 - break_even) * repaid - break_even * defaulted,
    }


def read_at(x, y, value):
    """Curve *y* where curve *x*, which falls as the cutoff rises, equals *value*."""
    return np.interp(value, x.to_numpy()[::-1], np.asarray(y)[::-1])


def two_cutoffs(good, bad, approved, point):
    """The pair of cutoffs a coin flip mixes to reach *point*, with the fewest people between.

    *point* is (bad approved, good approved), under the group's curve.
    """
    dx, dy = bad.to_numpy() - point[0], good.to_numpy() - point[1]
    cutoff, people = good.index.to_numpy(), approved.to_numpy()
    pairs = []
    for low in np.flatnonzero((dx >= 0) & (dy >= 0)):
        # The line from the low cutoff through the point meets the curve again at the high one.
        beyond = np.flatnonzero((dx <= 0) & (dy <= 0) & (dx[low] * dy <= dy[low] * dx))
        if len(beyond):
            high = beyond[0]
            pairs.append((people[low] - people[high], cutoff[low], cutoff[high]))
    return min(pairs)[1:]


def lend(cumulative, bad, people, break_even=0.82):
    """Each rule's most profitable version: one row per rule and group."""
    c = curves(cumulative, bad, break_even)
    weight = people / people.sum()
    grid = np.linspace(0, 1, STEPS)
    rows = []

    def add(rule, group, cutoff, approved, good, bad_, profit):
        rows.append((rule, group, cutoff, approved, good, bad_, profit))

    def by_cutoff(rule, cutoffs):
        for group, cutoff in cutoffs.items():
            at = [np.interp(cutoff, c[k].index, c[k][group]) for k in c]
            add(rule, group, cutoff, *at)

    by_cutoff("Max profit", c["profit"].idxmax())
    single = (c["profit"] * weight).sum(axis=1).idxmax()
    by_cutoff("Single cutoff", dict.fromkeys(weight.index, single))

    for rule, equal in [("Equal opportunity", "good_approved"), ("Demographic parity", "approved")]:
        profit = sum(weight[g] * read_at(c[equal][g], c["profit"][g], grid) for g in weight.index)
        level = grid[profit.argmax()]
        by_cutoff(
            rule, {g: read_at(c[equal][g], c[equal].index, level) for g in weight.index}
        )

    # Every group must sit at one point under all the curves: the lowest curve bounds it.
    good = np.min(
        [read_at(c["bad_approved"][g], c["good_approved"][g], grid) for g in weight.index], axis=0
    )
    repay = 1 - (cumulative.diff().fillna(cumulative.iloc[:1]) * bad / 1e4).sum()
    pool = (weight * repay).sum()
    best = ((1 - break_even) * good * pool - break_even * grid * (1 - pool)).argmax()
    x, y = grid[best], good[best]
    for g in weight.index:
        profit = (1 - break_even) * y * repay[g] - break_even * x * (1 - repay[g])
        add("Equalized odds", g, np.nan, y * repay[g] + x * (1 - repay[g]), y, x, profit)

    result = pd.DataFrame(
        rows,
        columns=["rule", "group", "cutoff", "approved", "good_approved", "bad_approved", "profit"],
    )
    return result.sort_values("rule", key=lambda r: r.map(RULES.index), kind="stable", ignore_index=True)


def share_of_max(result, people):
    """Each rule's profit over all groups, as a percent of the most any rule can make."""
    total = (result["profit"] * result["group"].map(people)).groupby(result["rule"]).sum()
    return (100 * total / total["Max profit"]).reindex(RULES)
