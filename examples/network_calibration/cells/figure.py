# @name Then too sure, now not sure enough
import matplotlib.pyplot as plt

plt.style.use("strata")


def draw_today(today):
    fig, (left, right) = plt.subplots(1, 2, figsize=(11, 4), sharey=True)
    rows = np.arange(len(today))
    colors = np.where(today["too_sure_by"] > 0, "C1", "C2")
    left.barh(rows, today["too_sure_by"], 0.6, color=colors)
    left.axvline(0, color="0.5", lw=1)
    left.set_yticks(rows, today["network"] + ", " + today["year"].astype(str))
    left.invert_yaxis()
    left.set_title("Confidence less accuracy")
    left.set_xlabel("not sure enough  |  too sure, points")
    fixes = {
        "ece": ("as trained", "C1"),
        "ece_temperature": ("one temperature", "C0"),
        "ece_curve": ("a rising curve", "C3"),
    }
    right.hlines(rows, today[[*fixes]].min(axis=1), today[[*fixes]].max(axis=1), color="0.7", lw=2)
    for column, (label, color) in fixes.items():
        right.plot(today[column], rows, "o", color=color, label=label)
    right.set_xlim(0)
    right.set_title("Calibration error")
    right.set_xlabel("ECE, %")
    right.legend(ncols=3, loc="lower center", bbox_to_anchor=(0.5, 1.09))
    fig.tight_layout()
    return fig


draw_today(today)
