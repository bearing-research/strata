# @name Figure 4: before and after
import matplotlib.pyplot as plt

plt.style.use("strata")


def draw_reliability(ax, confidence, right, title):
    """A bar is how often answers are right; its end, how far that is from how sure they are."""
    _, sure, correct = in_bins(confidence, right)
    middle = (np.arange(BINS) + 0.5) / BINS
    both = np.minimum(sure, correct)
    for height, bottom, color, label in (
        (both, 0, "C0", "right"),
        (sure - both, both, "C1", "too sure"),
        (correct - both, both, "C2", "not sure enough"),
    ):
        ax.bar(middle, height, 0.92 / BINS, bottom, color=color, label=label)
    ax.plot([0, 1], [0, 1], color="0.5", lw=1, ls="--")
    ax.set(xlim=(0, 1), ylim=(0, 1), xlabel="confidence")
    ax.set_title(f"{title}\nECE {calibration_error(confidence, right):.1f}%")


def draw_methods(name):
    shown = ["Uncalibrated", "Temp. scaling", "Hist. binning", "Isotonic"]
    fig, axes = plt.subplots(1, 4, figsize=(11, 3.5), sharey=True)
    for ax, method in zip(axes, shown, strict=True):
        draw_reliability(ax, *fixed[name, method], method)
    axes[0].set_ylabel("share right")
    fig.legend(*axes[0].get_legend_handles_labels(), ncols=3, loc="upper center")
    fig.tight_layout(rect=(0, 0, 1, 0.91))
    return fig


draw_methods("CIFAR-100, ResNet-110 (SD)")
