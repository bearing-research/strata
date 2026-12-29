<!-- strata example run, source bfaa792b713a9cfe -->
# On Calibration of Modern Neural Networks, rebuilt

Chuan Guo, Geoff Pleiss, Yu Sun and Kilian Weinberger, ICML 2017
([paper](https://arxiv.org/abs/1706.04599)).

A network says it is 90% sure. Is it right nine times in ten? In 2017 this paper showed that
the best networks of the day were far too sure of themselves, and that one number fixes most
of it: divide the network's scores by a *temperature*, learned from a few thousand labelled
images. It is still the first thing to try.

This notebook rebuilds the measure and the six fixes, checks them on twelve networks like the
paper's, and then asks what the paper did not: how low the error can go, how few images are
enough, and whether networks from up to 2023 still behave this way.

**What came out**

- One number does fix the paper's networks. On CIFAR-100 the error falls from 12 to 21% to
  between 1 and 2.5%, and on ImageNet the paper's two networks come out within about one
  point of its table.
- Fifty labelled images do most of the work: on CIFAR-100 the average error is 3 to 4%.
- Nine of the paper's twelve results for temperature scaling are as low as a perfectly
  calibrated network would score by luck. Below that, a lower number says nothing.
- Newer networks are off in other ways. Of the four from 2021 on, three are less sure than
  they should be, by 5 to 9 points, and Swin is too sure of hard images and not sure enough
  of easy ones. One temperature still leaves 2 to 4%. A curve learned from the same images
  leaves about 1%.

That newer networks can be less sure than they should be was reported by
[Minderer et al. (2021)](https://arxiv.org/abs/2106.07998) and
[Hekler et al. (2025)](https://arxiv.org/abs/2506.09593), whose networks these are. That this
error is never zero by luck alone is known too
([Roelofs et al., 2022](https://arxiv.org/abs/2012.08668)).

Press **Run All**. The first run downloads 39 MB. The rest takes about two minutes on four
cores.

## Read what twelve networks answered

<sub>**kind** python</sub>

```python
# @name Read what twelve networks answered
# @fetch answers_file https://huggingface.co/datasets/probkit/CalArena/resolve/c2d20acde32ad811aa0a86f7452e106213e29cf2/cv-multiclass.h5
import h5py
import numpy as np
import pandas as pd

# Name here: where it is in the file, and its test error in the paper.
NETWORKS = {
    "Birds, ResNet-50": ("birds/resnet50", 22.54),
    "CIFAR-10, ResNet-110": ("c10/resnet110", 6.21),
    "CIFAR-10, ResNet-110 (SD)": ("c10/resnet110_SD", 5.64),
    "CIFAR-10, Wide ResNet-32": ("c10/resnet_wide32", 6.96),
    "CIFAR-10, DenseNet-40": ("c10/densenet40", 5.91),
    "CIFAR-10, LeNet-5": ("c10/lenet5", 15.57),
    "CIFAR-100, ResNet-110": ("c100/resnet110", 27.83),
    "CIFAR-100, ResNet-110 (SD)": ("c100/resnet110_SD", 24.91),
    "CIFAR-100, Wide ResNet-32": ("c100/resnet_wide32", 28.0),
    "CIFAR-100, DenseNet-40": ("c100/densenet40", 26.45),
    "CIFAR-100, LeNet-5": ("c100/lenet5", 44.92),
    "SVHN, ResNet-152 (SD)": ("SVHN/resnet152_SD", 1.98),
}
with h5py.File(answers_file) as file:
    answers = {
        name: {
            # What the network said about each image: a probability for every class.
            part: (file[place][f"probas_{key}"][:], file[place][f"labels_{key}"][:])
            for part, key in (("validation", "cal"), ("test", "test"))
        }
        for name, (place, _) in NETWORKS.items()
    }


def percent_wrong(said, label):
    return 100 * (said.argmax(1) != label).mean()


pd.DataFrame(
    [
        {
            "network": name,
            "classes": parts["test"][0].shape[1],
            "validation_images": len(parts["validation"][1]),
            "test_images": len(parts["test"][1]),
            "error_paper": NETWORKS[name][1],
            "error_here": round(percent_wrong(*parts["test"]), 2),
        }
        for name, parts in answers.items()
    ]
)
```

**Output**

| network | classes | validation_images | test_images | error_paper | error_here |
| --- | --- | --- | --- | --- | --- |
| Birds, ResNet-50 | 200 | 2897 | 2897 | 22.54 | 26.86 |
| CIFAR-10, ResNet-110 | 10 | 5000 | 10000 | 6.21 | 6.44 |
| CIFAR-10, ResNet-110 (SD) | 10 | 5000 | 10000 | 5.64 | 5.96 |
| CIFAR-10, Wide ResNet-32 | 10 | 5000 | 10000 | 6.96 | 6.07 |
| CIFAR-10, DenseNet-40 | 10 | 5000 | 10000 | 5.91 | 7.58 |
| CIFAR-10, LeNet-5 | 10 | 5000 | 10000 | 15.57 | 27.26 |
| CIFAR-100, ResNet-110 | 100 | 5000 | 10000 | 27.83 | 28.52 |
| CIFAR-100, ResNet-110 (SD) | 100 | 5000 | 10000 | 24.91 | 27.17 |

*…showing 8 of 12 rows*

## How sure, and how often right

Take every image a network is about 70% sure of. If it is well calibrated, it is right on 70%
of them. **ECE**, the paper's expected calibration error, sorts the answers into 15 bins by
confidence, takes the gap between sure and right in each, and averages over the answers. Zero
is best.

The paper then tries six fixes. All of them learn from a few thousand labelled images that
the network was not trained on, and none of them trains the network again.

## Measure calibration

<sub>**kind** python</sub>

```python
# @name Measure calibration
BINS = 15  # as in the paper


def in_bins(confidence, right, bins=BINS):
    """How many answers fall in each bin of confidence, how sure they are, how often right."""
    place = np.clip(np.ceil(confidence * bins).astype(int) - 1, 0, bins - 1)
    count = np.bincount(place, minlength=bins)
    share = 1 / np.maximum(count, 1)
    sure = np.bincount(place, confidence, bins) * share
    return count, sure, np.bincount(place, right, bins) * share


def calibration_error(confidence, right, bins=BINS):
    """The paper's ECE, in percent: the gap between sure and right, averaged over answers."""
    count, sure, correct = in_bins(confidence, right, bins)
    return 100 * (count * np.abs(sure - correct)).sum() / count.sum()


def top_answer(said, label):
    """The network's confidence in its answer to each image, and whether it is right."""
    return said.max(1).astype(np.float64), said.argmax(1) == label
```

## The paper's six ways to fix it

<sub>**kind** python</sub>

```python
# @name The paper's six ways to fix it
# Each takes what a network said about the validation images, their labels, and what it said
# about the test images, and gives new probabilities for those.
from scipy.optimize import isotonic_regression, minimize, minimize_scalar
from scipy.special import betaln, log_softmax, softmax


def logits(said):
    """The network's scores before the softmax, up to a constant that changes nothing."""
    return np.log(np.maximum(said.astype(np.float64), np.finfo(np.float32).tiny))


def fit_temperature(said, label):
    """The one number that makes the validation labels most likely."""
    scores, rows = logits(said), np.arange(len(label))

    def loss(log_t):
        return -log_softmax(scores / np.exp(log_t), axis=1)[rows, label].mean()

    return np.exp(minimize_scalar(loss, bounds=(-3, 3), method="bounded").x)


def temperature_scaling(said, label, test):
    return softmax(logits(test) / fit_temperature(said, label), axis=1)


def fit_scaling(said, label, matrix, rounds=100):
    """Weights and offsets for the scores: one weight a class, or one for each pair."""
    scores, (n, k) = logits(said), said.shape
    truth = np.eye(k)[label]

    def loss(values):
        weights, offsets = values[:-k], values[-k:]
        scaled = scores @ weights.reshape(k, k) if matrix else scores * weights
        logs = log_softmax(scaled + offsets, axis=1)
        miss = (np.exp(logs) - truth) / n
        slope = scores.T @ miss if matrix else (scores * miss).sum(0)
        return -(logs * truth).sum() / n, np.concatenate([slope.ravel(), miss.sum(0)])

    start = np.concatenate([np.eye(k).ravel() if matrix else np.ones(k), np.zeros(k)])
    values = minimize(loss, start, jac=True, method="L-BFGS-B", options={"maxiter": rounds}).x
    return values[:-k], values[-k:]


def vector_scaling(said, label, test):
    weights, offsets = fit_scaling(said, label, matrix=False)
    return softmax(logits(test) * weights + offsets, axis=1)


def matrix_scaling(said, label, test):
    weights, offsets = fit_scaling(said, label, matrix=True)
    k = said.shape[1]
    return softmax(logits(test) @ weights.reshape(k, k) + offsets, axis=1)


def class_by_class(fix):
    """Fix every class on its own, "this one or not", then make each image add up to one."""

    def fixed(said, label, test):
        columns = [fix(said[:, c], label == c, test[:, c]) for c in range(said.shape[1])]
        out = np.stack(columns, axis=1)
        total = out.sum(1, keepdims=True)
        return np.divide(out, total, out=np.full_like(out, 1 / out.shape[1]), where=total > 0)

    return fixed


def equal_count_bins(values, truth, bins):
    """Cut sorted values so that every bin holds about as many: the cuts, and what falls in."""
    cut = np.arange(1, bins) * len(values) // bins
    edges = np.unique((values[cut - 1] + values[cut]) / 2)
    ends = np.concatenate([[0], np.searchsorted(values, edges, side="right"), [len(values)]])
    return edges, np.diff(ends), np.diff(np.concatenate([[0], np.cumsum(truth)])[ends])


@class_by_class
def histogram_binning(values, truth, test, bins=50):
    order = np.argsort(values)
    edges, count, true = equal_count_bins(values[order], truth[order], bins)
    return (true / np.maximum(count, 1))[np.searchsorted(edges, test)]


@class_by_class
def isotonic(values, truth, test):
    level, place, count = np.unique(values, return_inverse=True, return_counts=True)
    rising = isotonic_regression(np.bincount(place, truth) / count, weights=count).x
    return np.interp(test, level, rising)


@class_by_class
def bayesian_binning(values, truth, test, prior=2):
    """BBQ (Naeini et al., 2015): many binnings, each weighted by how well it fits."""
    order = np.argsort(values)
    values, truth, root = values[order], truth[order], len(values) ** (1 / 3)
    place = np.argsort(test)
    asked = test[place]
    evidence, guesses = [], []
    for bins in range(max(1, int(root / 10)), int(np.ceil(10 * root)) + 1):
        edges, count, true = equal_count_bins(values, truth, bins)
        limits = np.concatenate([[0], edges, [1]])
        middle = np.clip((limits[1:] + limits[:-1]) / 2, 1e-9, 1 - 1e-9)
        yes, no = prior / len(count) * middle, prior / len(count) * (1 - middle)
        evidence.append((betaln(true + yes, count - true + no) - betaln(yes, no)).sum())
        ends = np.concatenate([[0], np.searchsorted(asked, edges, side="right"), [len(asked)]])
        guesses.append(np.repeat((true + yes) / (count + yes + no), np.diff(ends)))
    out = np.empty(len(test))
    out[place] = softmax(evidence) @ np.array(guesses)
    return out


METHODS = {
    "Uncalibrated": lambda said, label, test: test,
    "Hist. binning": histogram_binning,
    "Isotonic": isotonic,
    "BBQ": bayesian_binning,
    "Temp. scaling": temperature_scaling,
    "Vector scaling": vector_scaling,
    "Matrix scaling": matrix_scaling,
}
```

## Fix every network every way

<sub>**kind** python</sub>

```python
# @name Fix every network every way
# @timeout 1800
import os
from concurrent.futures import ThreadPoolExecutor


def one_fix(job):
    name, method = job
    (said, label), (test, test_label) = (answers[name][part] for part in ("validation", "test"))
    return top_answer(METHODS[method](said, label, test), test_label)


jobs = [(name, method) for method in reversed(METHODS) for name in answers]
with ThreadPoolExecutor(os.cpu_count()) as pool:
    fixed = dict(zip(jobs, pool.map(one_fix, jobs), strict=True))
scores = pd.DataFrame(
    [
        {
            "network": name,
            "method": method,
            "ece": calibration_error(*fixed[name, method]),
            "error": 100 * (1 - fixed[name, method][1].mean()),
        }
        for name in answers
        for method in METHODS
    ]
)
scores
```

**Output**

| network | method | ece | error |
| --- | --- | --- | --- |
| Birds, ResNet-50 | Uncalibrated | 2.353 | 26.86 |
| Birds, ResNet-50 | Hist. binning | 6.263 | 58.47 |
| Birds, ResNet-50 | Isotonic | 5.222 | 27.79 |
| Birds, ResNet-50 | BBQ | 3.903 | 37.35 |
| Birds, ResNet-50 | Temp. scaling | 1.687 | 26.86 |
| Birds, ResNet-50 | Vector scaling | 4.483 | 27.41 |
| Birds, ResNet-50 | Matrix scaling | 15.64 | 31.9 |
| CIFAR-10, ResNet-110 | Uncalibrated | 4.75 | 6.44 |

*…showing 8 of 84 rows*

## The paper's Table 1

Six fixes on twelve networks: every row of the paper's Table 1 on CIFAR-10, CIFAR-100, SVHN
and Birds. The networks are not the authors' own, but ones that Kull and others trained by
the same recipes in 2019, with the same number of images held out. Their two LeNets are much weaker than the paper's, so compare those rows with care.

Two settings are choices of this notebook, because the paper does not give them:

- **Histogram binning** cuts each class into 50 bins that hold equally many images. That
  comes closest to the paper on both calibration and errors.
- **Matrix scaling** stops after 100 rounds. With 10,100 numbers to learn from 5,000 images it
  never settles, and gets worse the longer it runs.

## Table 1: calibration error, the paper's and here

<sub>**kind** python</sub>

```python
# @name Table 1: calibration error, the paper's and here
# ECE in percent, in the order of METHODS.
PAPER_TABLE_1 = {
    "Birds, ResNet-50": [9.19, 4.34, 5.22, 4.12, 1.85, 3.0, 21.13],
    "CIFAR-10, ResNet-110": [4.6, 0.58, 0.81, 0.54, 0.83, 0.88, 1.0],
    "CIFAR-10, ResNet-110 (SD)": [4.12, 0.67, 1.11, 0.9, 0.6, 0.64, 0.72],
    "CIFAR-10, Wide ResNet-32": [4.52, 0.72, 1.08, 0.74, 0.54, 0.6, 0.72],
    "CIFAR-10, DenseNet-40": [3.28, 0.44, 0.61, 0.81, 0.33, 0.41, 0.41],
    "CIFAR-10, LeNet-5": [3.02, 1.56, 1.85, 1.59, 0.93, 1.15, 1.16],
    "CIFAR-100, ResNet-110": [16.53, 2.66, 4.99, 5.46, 1.26, 1.32, 25.49],
    "CIFAR-100, ResNet-110 (SD)": [12.67, 2.46, 4.16, 3.58, 0.96, 0.9, 20.09],
    "CIFAR-100, Wide ResNet-32": [15.0, 3.01, 5.85, 5.77, 2.32, 2.57, 24.44],
    "CIFAR-100, DenseNet-40": [10.37, 2.68, 4.51, 3.59, 1.18, 1.09, 21.87],
    "CIFAR-100, LeNet-5": [4.85, 6.48, 2.35, 3.77, 2.02, 2.09, 13.24],
    "SVHN, ResNet-152 (SD)": [0.44, 0.14, 0.28, 0.22, 0.17, 0.27, 0.17],
}
paper_ece = pd.DataFrame.from_dict(PAPER_TABLE_1, orient="index", columns=list(METHODS))
here_ece = scores.pivot(index="network", columns="method", values="ece")
here_ece = here_ece.loc[list(answers), list(METHODS)]
table_1 = pd.concat({"paper": paper_ece, "here": here_ece}, axis=1).swaplevel(axis=1)
table_1 = table_1[[(m, who) for m in METHODS for who in ("paper", "here")]].round(2)
table_1.columns = [f"{method}, {who}" for method, who in table_1.columns]
table_1 = table_1.rename_axis("network").reset_index()
table_1
```

**Output**

| network | Uncalibrated, paper | Uncalibrated, here | Hist. binning, paper | Hist. binning, here | Isotonic, paper | Isotonic, here | BBQ, paper | BBQ, here | Temp. scaling, paper | Temp. scaling, here | Vector scaling, paper | Vector scaling, here | Matrix scaling, paper | Matrix scaling, here |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Birds, ResNet-50 | 9.19 | 2.35 | 4.34 | 6.26 | 5.22 | 5.22 | 4.12 | 3.9 | 1.85 | 1.69 | 3 | 4.48 | 21.13 | 15.64 |
| CIFAR-10, ResNet-110 | 4.6 | 4.75 | 0.58 | 0.93 | 0.81 | 1.47 | 0.54 | 1.17 | 0.83 | 1.13 | 0.88 | 1.21 | 1 | 1.56 |
| CIFAR-10, ResNet-110 (SD) | 4.12 | 4.11 | 0.67 | 1.03 | 1.11 | 1.03 | 0.9 | 0.77 | 0.6 | 0.56 | 0.64 | 0.89 | 0.72 | 0.86 |
| CIFAR-10, Wide ResNet-32 | 4.52 | 4.51 | 0.72 | 0.69 | 1.08 | 1.19 | 0.74 | 0.87 | 0.54 | 0.78 | 0.6 | 0.74 | 0.72 | 1.12 |
| CIFAR-10, DenseNet-40 | 3.28 | 5.5 | 0.44 | 1.45 | 0.61 | 1.68 | 0.81 | 1.26 | 0.33 | 0.95 | 0.41 | 1.13 | 0.41 | 1.19 |
| CIFAR-10, LeNet-5 | 3.02 | 5.18 | 1.56 | 1.99 | 1.85 | 2.26 | 1.59 | 2 | 0.93 | 1.67 | 1.15 | 1.51 | 1.16 | 1.34 |
| CIFAR-100, ResNet-110 | 16.53 | 18.48 | 2.66 | 3.24 | 4.99 | 6.19 | 5.46 | 2.33 | 1.26 | 2.38 | 1.32 | 2.74 | 25.49 | 15.26 |
| CIFAR-100, ResNet-110 (SD) | 12.67 | 15.86 | 2.46 | 3.46 | 4.16 | 4.89 | 3.58 | 2.19 | 0.96 | 1.21 | 0.9 | 1.77 | 20.09 | 18.01 |

*…showing 8 of 12 rows*

## Figure 4: before and after

<sub>**kind** python</sub>

```python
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
```

![cell output](../assets/examples/runs/network_calibration-1.webp)

## Best, or just lucky?

The paper calls temperature scaling the best of the six on images. Drawing the test images
again, 200 times, shows which wins are clear and which are within luck.

## Is temperature scaling the best of them?

<sub>**kind** python</sub>

```python
# @name Is temperature scaling the best of them?
def error_gap(name, rival, picks):
    """ECE after *rival* less ECE after temperature scaling, on the same draws of images."""
    ours, theirs = fixed[name, "Temp. scaling"], fixed[name, rival]
    return np.array(
        [
            calibration_error(*(x[p] for x in theirs)) - calibration_error(*(x[p] for x in ours))
            for p in picks
        ]
    )


rng = np.random.default_rng(0)
contest = []
for name, parts in answers.items():
    n = len(parts["test"][1])
    picks = [rng.integers(0, n, n) for _ in range(200)]
    for rival in ("Hist. binning", "Isotonic", "BBQ", "Vector scaling", "Matrix scaling"):
        low, high = np.quantile(error_gap(name, rival, picks), [0.025, 0.975])
        outcome = "better" if low > 0 else "worse" if high < 0 else "too close to call"
        contest.append({"network": name, "against": rival, "temperature_scaling_is": outcome})
contest = pd.DataFrame(contest)
tally = contest.groupby("against", sort=False)["temperature_scaling_is"].value_counts()
tally = tally.unstack(fill_value=0).reindex(
    columns=["better", "too close to call", "worse"], fill_value=0
)
tally.rename_axis("temperature scaling against").reset_index()
```

**Output**

| temperature scaling against | better | too close to call | worse |
| --- | --- | --- | --- |
| Hist. binning | 8 | 4 | 0 |
| Isotonic | 8 | 3 | 1 |
| BBQ | 4 | 8 | 0 |
| Vector scaling | 1 | 11 | 0 |
| Matrix scaling | 7 | 4 | 1 |

## What the two scalings learn

<sub>**kind** python</sub>

```python
# @name What the two scalings learn
learned = []
for name, parts in answers.items():
    said, label = parts["validation"]
    weights, _ = fit_scaling(said, label, matrix=False)
    learned.append(
        {
            "network": name,
            "temperature": fit_temperature(said, label),
            # Vector scaling multiplies, so one over its weight is a class's temperature.
            "lowest_class_temperature": 1 / weights.max(),
            "highest_class_temperature": 1 / weights.min(),
        }
    )
learned = pd.DataFrame(learned)
learned.round(2)
```

**Output**

| network | temperature | lowest_class_temperature | highest_class_temperature |
| --- | --- | --- | --- |
| Birds, ResNet-50 | 0.99 | 0.1 | 2.12 |
| CIFAR-10, ResNet-110 | 2.4 | 1.6 | 3.14 |
| CIFAR-10, ResNet-110 (SD) | 2.64 | 1.61 | 3.13 |
| CIFAR-10, Wide ResNet-32 | 3.1 | 2.09 | 4.06 |
| CIFAR-10, DenseNet-40 | 2.88 | 2.05 | 3.64 |
| CIFAR-10, LeNet-5 | 1.26 | 0.97 | 1.38 |
| CIFAR-100, ResNet-110 | 2.31 | 1.07 | 3.36 |
| CIFAR-100, ResNet-110 (SD) | 2.2 | 0.75 | 3.22 |

*…showing 8 of 12 rows*

## Set it yourself

Pick a network and move the temperature. At 1 it is as it was trained; higher makes it less
sure of everything. The answers never change, only how sure it says it is.

## Set the temperature yourself

<sub>**kind** widget</sub>

```text
# @live
# @name Set the temperature yourself
network = dropdown(["Birds, ResNet-50", "CIFAR-10, ResNet-110", "CIFAR-10, ResNet-110 (SD)", "CIFAR-10, Wide ResNet-32", "CIFAR-10, DenseNet-40", "CIFAR-10, LeNet-5", "CIFAR-100, ResNet-110", "CIFAR-100, ResNet-110 (SD)", "CIFAR-100, Wide ResNet-32", "CIFAR-100, DenseNet-40", "CIFAR-100, LeNet-5", "SVHN, ResNet-152 (SD)"], default="CIFAR-100, ResNet-110 (SD)")
temperature = slider(0.5, 5, step=0.1, default=1.5)
```

## At that temperature

<sub>**kind** python</sub>

```python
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
```

![cell output](../assets/examples/runs/network_calibration-2.webp)

```text title="stdout"
The validation images ask for 2.20.
```

## How low can it go?

Even a perfectly calibrated network does not score zero: 10,000 images are a sample, and the
bins come out a little off by luck. So take each network's confidences after temperature
scaling, pretend they are exactly right, and draw who is right 500 times. *Perfect* is the
usual score of such a network, and one draw in 20 goes above *perfect_1_in_20*.

## What a perfectly calibrated network would score

<sub>**kind** python</sub>

```python
# @name What a perfectly calibrated network would score
rng = np.random.default_rng(0)
DRAWS = 500


def by_chance(confidence):
    """ECE of answers that are right exactly as often as they claim: only luck is left."""
    draws = [
        calibration_error(confidence, rng.random(len(confidence)) < confidence)
        for _ in range(DRAWS)
    ]
    return np.mean(draws), np.quantile(draws, 0.95)


chance = []
for name in answers:
    typical, high = by_chance(fixed[name, "Temp. scaling"][0])
    chance.append(
        {
            "network": name,
            "paper": paper_ece.loc[name, "Temp. scaling"],
            "here": here_ece.loc[name, "Temp. scaling"],
            "perfect": typical,
            "perfect_1_in_20": high,
        }
    )
chance = pd.DataFrame(chance)
chance.round(2)
```

**Output**

| network | paper | here | perfect | perfect_1_in_20 |
| --- | --- | --- | --- | --- |
| Birds, ResNet-50 | 1.85 | 1.69 | 1.94 | 2.69 |
| CIFAR-10, ResNet-110 | 0.83 | 1.13 | 0.5 | 0.69 |
| CIFAR-10, ResNet-110 (SD) | 0.6 | 0.56 | 0.5 | 0.69 |
| CIFAR-10, Wide ResNet-32 | 0.54 | 0.78 | 0.51 | 0.71 |
| CIFAR-10, DenseNet-40 | 0.33 | 0.95 | 0.54 | 0.77 |
| CIFAR-10, LeNet-5 | 0.93 | 1.67 | 1.04 | 1.41 |
| CIFAR-100, ResNet-110 | 1.26 | 2.38 | 1.05 | 1.43 |
| CIFAR-100, ResNet-110 (SD) | 0.96 | 1.21 | 1.01 | 1.37 |

*…showing 8 of 12 rows*

## How many labelled images does it take?

The paper uses about 5,000. Here the temperature is learned from fewer, drawn at random 20
times for each size, and the average error is below. *None* is the network as trained.

## How many labelled images does it take?

<sub>**kind** python</sub>

```python
# @name How many labelled images does it take?
rng = np.random.default_rng(0)
SIZES = (50, 100, 200, 500, 1000, 2000)
few = []
for name, parts in answers.items():
    (said, label), (test, test_label) = parts["validation"], parts["test"]
    for size in SIZES:
        for draw in range(20):
            some = rng.choice(len(label), size, replace=False)
            after = softmax(logits(test) / fit_temperature(said[some], label[some]), axis=1)
            error = calibration_error(*top_answer(after, test_label))
            few.append({"network": name, "images": size, "draw": draw, "ece": error})
few = pd.DataFrame(few)
left = few.groupby(["network", "images"])["ece"].mean().unstack().loc[list(answers)]
left.insert(0, "none", here_ece["Uncalibrated"])
left["all"] = here_ece["Temp. scaling"]
left.round(2).reset_index()
```

**Output**

| network | none | 50 | 100 | 200 | 500 | 1000 | 2000 | all |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Birds, ResNet-50 | 2.35 | 3.99 | 2.4 | 2.22 | 2.04 | 1.96 | 2 | 1.69 |
| CIFAR-10, ResNet-110 | 4.75 | 2.14 | 1.48 | 1.42 | 1.17 | 1.13 | 1.04 | 1.13 |
| CIFAR-10, ResNet-110 (SD) | 4.11 | 1.97 | 1.43 | 1.15 | 0.9 | 0.65 | 0.53 | 0.56 |
| CIFAR-10, Wide ResNet-32 | 4.51 | 2.22 | 1.51 | 1.16 | 0.98 | 0.89 | 0.83 | 0.78 |
| CIFAR-10, DenseNet-40 | 5.5 | 1.92 | 1.46 | 1.3 | 0.94 | 0.95 | 0.95 | 0.95 |
| CIFAR-10, LeNet-5 | 5.18 | 4.62 | 2.71 | 2.31 | 1.89 | 1.78 | 1.72 | 1.67 |
| CIFAR-100, ResNet-110 | 18.48 | 4.21 | 2.98 | 2.65 | 2.49 | 2.5 | 2.33 | 2.38 |
| CIFAR-100, ResNet-110 (SD) | 15.86 | 2.86 | 2.16 | 2.08 | 1.54 | 1.3 | 1.28 | 1.21 |

*…showing 8 of 12 rows*

```text title="stderr"
/home/user/strata/src/strata/notebook/serializer.py:897: UserWarning: The DataFrame has column names of mixed type. They will be converted to strings and not roundtrip correctly.
  table = pa.Table.from_pandas(value)
```

## Do today's networks still do this?

The paper's networks are from 2015 to 2017. The same check on ImageNet, for the paper's two
networks and six others, up to 2023. The full answers are a 1.5 GB file, so
this notebook ships them summed up in `data/imagenet.csv`, with the script that made it.

The *curve* is a second fix that also leaves every answer as it was. From the same labelled
images, it learns how often the network is right at each confidence, and only asks that this
never falls as confidence grows.

## Nine years on: eight networks on ImageNet

<sub>**kind** python  ·  **mounts** shipped</sub>

```python
# @name Nine years on: eight networks on ImageNet
# @mount shipped data ro
imagenet = pd.read_csv(shipped / "imagenet.csv")
# The paper's two rows on ImageNet: ECE as trained, and after temperature scaling.
PAPER_IMAGENET = pd.DataFrame(
    {"ResNet-152": [5.48, 1.86], "DenseNet-161": [6.28, 1.99]},
    index=["paper_ece", "paper_ece_temperature"],
).T


def sum_up(bins):
    share = bins["images"] / bins["images"].sum()
    gap = bins["confidence"] - bins["right"]
    return pd.Series(
        {
            "right": 100 * (share * bins["right"]).sum(),
            "sure": 100 * (share * bins["confidence"]).sum(),
            "ece": 100 * (share * gap.abs()).sum(),
        }
    )


by_fix = imagenet.groupby(["fix", "network"], sort=False)
summed = by_fix[["images", "confidence", "right"]].apply(sum_up)
trained = summed.loc["none"]
today = pd.DataFrame(
    {
        "year": by_fix["year"].first()["none"],
        "right": trained["right"],
        "sure": trained["sure"],
        "too_sure_by": trained["sure"] - trained["right"],
        "temperature": by_fix["temperature"].first()["temperature"],
        "ece": trained["ece"],
        "ece_temperature": summed.loc["temperature", "ece"],
        "ece_curve": summed.loc["curve", "ece"],
    }
)
today = today.join(PAPER_IMAGENET).rename_axis("network").reset_index()
today.round(2)
```

**Output**

| network | year | right | sure | too_sure_by | temperature | ece | ece_temperature | ece_curve | paper_ece | paper_ece_temperature |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| ResNet-50 | 2015 | 76.16 | 79.71 | 3.55 | 1.13 | 3.73 | 2.06 | 1.09 |  |  |
| ResNet-152 | 2015 | 76.2 | 82.75 | 6.54 | 1.26 | 6.54 | 2.08 | 0.66 | 5.48 | 1.86 |
| DenseNet-161 | 2016 | 77.05 | 82.77 | 5.72 | 1.22 | 5.72 | 1.94 | 0.75 | 6.28 | 1.99 |
| ViT-B/16 | 2020 | 81.85 | 85.4 | 3.55 | 1.06 | 3.84 | 2.94 | 0.57 |  |  |
| BEiT-B/16 | 2021 | 85.3 | 77.82 | -7.48 | 0.82 | 7.48 | 2.5 | 0.59 |  |  |
| Swin-S3-B | 2021 | 83.93 | 83.63 | -0.3 | 0.92 | 4.22 | 4.01 | 1.11 |  |  |
| ConvNeXt-B | 2022 | 86.17 | 76.79 | -9.38 | 0.81 | 9.38 | 2.35 | 1.19 |  |  |
| EVA-02-S/14 | 2023 | 85.84 | 80.39 | -5.45 | 0.85 | 5.46 | 2.91 | 1.03 |  |  |

## Then too sure, now not sure enough

<sub>**kind** python</sub>

```python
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
```

![cell output](../assets/examples/runs/network_calibration-3.webp)

## The same curve on the paper's networks

<sub>**kind** python</sub>

```python
# @name The same curve on the paper's networks
def fit_curve(confidence, right):
    """How often answers are right at each confidence, never falling as it grows."""
    level, place, count = np.unique(confidence, return_inverse=True, return_counts=True)
    return level, isotonic_regression(np.bincount(place, right) / count, weights=count).x


curve_ece = {}
for name, parts in answers.items():
    curve = fit_curve(*top_answer(*parts["validation"]))
    confidence, right = fixed[name, "Uncalibrated"]
    curve_ece[name] = calibration_error(np.interp(confidence, *curve), right)
both = here_ece[["Uncalibrated", "Temp. scaling"]].assign(curve=curve_ece)
both.columns = ["as_trained", "temperature", "curve"]
both.round(2).reset_index()
```

**Output**

| network | as_trained | temperature | curve |
| --- | --- | --- | --- |
| Birds, ResNet-50 | 2.35 | 1.69 | 2.05 |
| CIFAR-10, ResNet-110 | 4.75 | 1.13 | 1.01 |
| CIFAR-10, ResNet-110 (SD) | 4.11 | 0.56 | 0.52 |
| CIFAR-10, Wide ResNet-32 | 4.51 | 0.78 | 0.6 |
| CIFAR-10, DenseNet-40 | 5.5 | 0.95 | 1.25 |
| CIFAR-10, LeNet-5 | 5.18 | 1.67 | 1.78 |
| CIFAR-100, ResNet-110 | 18.48 | 2.38 | 1.79 |
| CIFAR-100, ResNet-110 (SD) | 15.86 | 1.21 | 1.86 |

*…showing 8 of 12 rows*

## The paper's sentences

Each verdict is the result of a comparison in the cell below, so it follows the numbers
upstream. "In part" means that some of what the sentence says holds, or on some networks.

Not checked: why networks are too sure (depth, width, batch normalization and weight decay,
which takes training dozens of them), the Stanford Cars network, the four text data sets, the
largest gap in any bin, and how long each fix takes.

## What the paper says, checked

<sub>**kind** python</sub>

```python
# @name What the paper says, checked
VERDICTS = {True: "holds", None: "in part", False: "does not hold"}


def verdict(marks):
    """One mark for each thing the sentence says, as one word."""
    marks = [bool(m) for m in marks]
    return VERDICTS[True if all(marks) else None if any(marks) else False]


def span(values, digits=1):
    return f"{values.min():.{digits}f} to {values.max():.{digits}f}"


ece, wrong = here_ece, scores.pivot(index="network", columns="method", values="error")
raw, cooled = ece["Uncalibrated"], ece["Temp. scaling"]
svhn = "SVHN, ResNet-152 (SD)"
many = [n for n in ece.index if n.startswith(("CIFAR-100", "Birds"))]
deep, small = "CIFAR-100, ResNet-110", "CIFAR-100, LeNet-5"
outcome = contest.groupby("against")["temperature_scaling_is"].value_counts().unstack(fill_value=0)
wins, losses = outcome["better"], outcome["worse"]
spread = learned["highest_class_temperature"] / learned["lowest_class_temperature"]
vector_gain = cooled - ece["Vector scaling"]
others = ["Isotonic", "BBQ"]
simplest = (ece[others].gt(ece["Hist. binning"], axis=0)).sum()
binning_cost = wrong["Hist. binning"] - wrong["Uncalibrated"]

claims = pd.DataFrame(
    [
        (
            "Most networks are off by 4 to 10%; SVHN's by less than 1%",
            f"{span(raw.drop(svhn))}%; SVHN's {raw[svhn]:.1f}%",
            verdict([*(raw.drop(svhn) > 4), raw[svhn] < 1]),
        ),
        (
            "An old, small LeNet is well calibrated and a deep ResNet is not",
            f"on CIFAR-100, LeNet-5 is off by {raw[small]:.1f}% and ResNet-110 by {raw[deep]:.1f}%",
            verdict([raw[small] < raw[deep], raw[small] < 5]),
        ),
        (
            "One number, the temperature, does better than every other fix on images",
            f"clearly better {wins.sum()} times of {len(contest)}, clearly worse {losses.sum()}",
            verdict(wins > len(ece) / 2),
        ),
        (
            "Temperature scaling leaves every answer as it was",
            "the error is the same on every network",
            verdict([wrong["Temp. scaling"].equals(wrong["Uncalibrated"].rename("Temp. scaling"))]),
        ),
        (
            "A temperature for each class comes out nearly the same for all, and no better",
            f"no better, but the highest is {span(spread)} times the lowest",
            verdict([vector_gain.max() < 0.5, spread.max() < 1.25]),
        ),
        (
            "Matrix scaling fails with a hundred classes or more",
            f"it leaves {span(ece.loc[many, 'Matrix scaling'])}% there",
            verdict([(ece.loc[many, "Matrix scaling"] > 5).all()]),
        ),
        (
            "The simplest binning does better than isotonic regression and BBQ",
            f"on {simplest['Isotonic']} and {simplest['BBQ']} of {len(ece)} networks",
            verdict(simplest > len(ece) / 2),
        ),
        (
            "Binning makes the network wrong more often",
            f"by up to {binning_cost.max():.1f} points; on {(binning_cost > 0).sum()} networks",
            verdict([(binning_cost > 0).sum() > len(ece) / 2]),
        ),
        (
            "Modern networks are too sure of themselves",
            f"on ImageNet, {(today['too_sure_by'] > 0).sum()} of {len(today)} are",
            verdict(today["too_sure_by"] > 0),
        ),
    ],
    columns=["the paper says", "here", "verdict"],
)
claims
```

**Output**

| the paper says | here | verdict |
| --- | --- | --- |
| Most networks are off by 4 to 10%; SVHN's by less than 1% | 2.4 to 21.2%; SVHN's 0.9% | in part |
| An old, small LeNet is well calibrated and a deep ResNet is not | on CIFAR-100, LeNet-5 is off by 12.1% and ResNet-110 by 18.5% | in part |
| One number, the temperature, does better than every other fix on images | clearly better 28 times of 60, clearly worse 2 | in part |
| Temperature scaling leaves every answer as it was | the error is the same on every network | holds |
| A temperature for each class comes out nearly the same for all, and no better | no better, but the highest is 1.3 to 20.4 times the lowest | in part |
| Matrix scaling fails with a hundred classes or more | it leaves 14.6 to 25.7% there | holds |
| The simplest binning does better than isotonic regression and BBQ | on 10 and 4 of 12 networks | in part |
| Binning makes the network wrong more often | by up to 31.6 points; on 11 networks | holds |

*…showing 8 of 9 rows*

## Use it

- **Your own network.** Save what it says about labelled images it was not trained on, one
  row an image and one column a class. `fit_temperature` takes that and the labels.
- **Look before you fix.** `draw_reliability` shows whether a network is too sure, not sure
  enough, or both at once. If both, no temperature will do: try `fit_curve`.
- **Another fix.** Write it as a function like those in *The paper's six ways to fix it* and
  add it to `METHODS`.
- **Cite the paper** for the ideas: Guo, Pleiss, Sun and Weinberger, *On Calibration of Modern
  Neural Networks*, ICML 2017. Cite this notebook for the check.

*Data: [CalArena](https://huggingface.co/datasets/probkit/CalArena) (Berta, Holzmüller, Bach
and Jordan, 2026, CC BY 4.0), which republishes the answers of networks trained by
[Kull et al. (2019)](https://github.com/markus93/NN_calibration) and collected by
[Hekler et al. (2025)](https://zenodo.org/records/15229730).*
