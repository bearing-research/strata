# @name At that temperature
import matplotlib.pyplot as plt

plt.style.use("strata")


def draw_temperature(name, temperature):
    test, label = answers[name]["test"]
    confidence, right = top_answer(softmax(logits(test) / temperature, axis=1), label)
    fig, ax = plt.subplots(figsize=(4.6, 4.2))
    draw_reliability(ax, confidence, right, f"{name}, temperature {temperature:g}")
    ax.set_ylabel("share right")
    ax.legend(loc="upper left")
    fig.tight_layout()
    return fig


print(f"The validation images ask for {fit_temperature(*answers[network]['validation']):.2f}.")
draw_temperature(network, temperature)
