# @name What each rule costs, by how people are grouped
def draw_costs(costs):
    rules = ["Equal opportunity", "Equalized odds", "Demographic parity"]
    fig, ax = plt.subplots(figsize=(9, 4.2))
    rows = np.arange(len(costs))
    for i, rule in enumerate(rules):
        ax.barh(rows + (i - 1) * 0.26, costs[rule], 0.26, label=rule, color=f"C{i + 1}")
    ax.set_yticks(rows, costs["groups"])
    ax.invert_yaxis()
    ax.set_title("Profit given up, % of the most possible")
    ax.legend(loc="lower right")
    fig.tight_layout()
    return fig


draw_costs(split_costs)
