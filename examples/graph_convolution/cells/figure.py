# @name The paper's split, and any other
import matplotlib.pyplot as plt

plt.style.use("strata")


def draw_models(runs, paper):
    shown = [m for m in MODELS if m != "Multi-layer perceptron"]
    fig, axes = plt.subplots(1, 3, figsize=(11, 3.9), sharey=True)
    rows = np.arange(len(shown))
    for ax, name in zip(axes, paper, strict=True):
        here = runs[(runs["dataset"] == name) & (runs["seed"] < RUNS)].groupby(["split", "model"])[
            "accuracy"
        ]
        mean, spread = here.mean(), here.std()
        for split, color, shift in (("the paper's", "C0", -0.14), ("random", "C1", 0.14)):
            ax.errorbar(
                mean[split][shown],
                rows + shift,
                xerr=spread[split][shown],
                fmt="o",
                color=color,
                label="the paper's split" if split == "the paper's" else "random splits",
            )
        ring = {"mfc": "none", "mec": "C3", "ms": 11, "label": "the paper"}
        ax.plot(paper[name][shown], rows - 0.14, "o", **ring)
        ax.set_title(name)
        ax.set_xlabel("test papers right, %")
    axes[0].set_yticks(rows, shown)
    axes[0].invert_yaxis()
    fig.legend(*axes[0].get_legend_handles_labels(), ncols=3, loc="upper center")
    fig.tight_layout(rect=(0, 0, 1, 0.92))
    return fig


draw_models(runs, PAPER_TABLE_3)
