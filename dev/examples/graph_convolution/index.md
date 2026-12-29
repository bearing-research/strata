# Graph convolutional networks, rebuilt

*Semi-Supervised Classification with Graph Convolutional Networks* (Kipf and Welling, ICLR
2017, [arXiv:1609.02907](https://arxiv.org/abs/1609.02907)), written out in NumPy, trained on
the same three citation networks, and checked against the paper's two main tables.

The first run downloads about 10 MB from GitHub. Training takes about four minutes on four
cores.

---

Thomas Kipf and Max Welling, ICLR 2017 ([paper](https://arxiv.org/abs/1609.02907)).

Say you have thousands of papers, know the subject of 20 from each field, and know who cites
whom. What are the others about? The paper's answer is a small neural network in which every
paper looks at its own words and those of the papers it is linked to. Most later work on
learning from graphs builds on it or compares with it.

This notebook writes that network out in NumPy, trains it on the same three citation
networks, checks the paper's two main tables, and then asks how much they depend on which
papers were chosen for training and testing.

**What came out**

- The paper's scores come out within half a point. For the six other models in its Table 3,
  17 of 18 scores come out within one point.
- The split of the papers it uses, which later work kept using, is a kind one: on Cora, 90
  of 100 random splits give a lower score.
- The paper's own way to use the links leads on all three networks in its Table 3. Here it
  has a clear lead on Pubmed, and on Citeseer and Cora another model does as well.
- Citeseer and Cora have 3 to 4% fewer links than the paper's table says, because its count
  takes in repeats and papers that cite themselves.

That a single split can mislead is known:
[Shchur et al. (2018)](https://arxiv.org/abs/1811.05868) showed it for four later models.
Here it is on this one.

Press **Run All**. The first run downloads about 10 MB. Training takes about four minutes on
four cores.

## Open the authors' files safely { .nb-cell }

```python
# @name Open the authors' files safely
# The data comes as Python pickles, and a pickle can run code as it opens. These hold sparse
# matrices, arrays and lists, so this reads those and refuses anything else.
import pickle
from collections import defaultdict

import numpy as np
import scipy.sparse as sp
from numpy._core.multiarray import _reconstruct

ALLOWED = {
    ("scipy.sparse.csr", "csr_matrix"): sp.csr_matrix,
    ("numpy.core.multiarray", "_reconstruct"): _reconstruct,
    ("numpy", "ndarray"): np.ndarray,
    ("numpy", "dtype"): np.dtype,
    ("collections", "defaultdict"): defaultdict,
    ("__builtin__", "list"): list,
}


class DataUnpickler(pickle.Unpickler):
    def find_class(self, module, name):
        if (module, name) not in ALLOWED:
            raise pickle.UnpicklingError(f"this file asks for {module}.{name}")
        return ALLOWED[module, name]


def unpickle(path):
    with open(path, "rb") as file:
        return DataUnpickler(file, encoding="latin1").load()


def read_graph(papers, classes, test_papers, test_classes, links, test_index):
    """One citation network: every paper's words and class, who cites whom, and the split."""
    x, tx, neighbors = unpickle(papers), unpickle(test_papers), unpickle(links)
    place = np.loadtxt(test_index, dtype=int)
    n = len(neighbors)
    # Some of Citeseer's test papers are in the links only: no words, and no class (-1).
    words = sp.lil_matrix((n, x.shape[1]), dtype=np.float32)
    words[: x.shape[0]], words[place] = x, tx
    label = np.full(n, -1)
    label[: x.shape[0]] = unpickle(classes).argmax(1)
    label[place] = unpickle(test_classes).argmax(1)
    pairs = {(min(a, b), max(a, b)) for a, others in neighbors.items() for b in others}
    a, b = np.array(sorted(pairs)).T
    one_way = sp.csr_matrix((np.ones(len(a), np.float32), (a, b)), (n, n))
    count = np.asarray(words.sum(1)).ravel()
    share = np.divide(1, count, out=np.zeros_like(count), where=count > 0)
    train = 20 * (label.max() + 1)
    return {
        "words": sp.csr_matrix(sp.diags(share) @ words.tocsr(), dtype=np.float32),
        "links": one_way.maximum(one_way.T).tocsr(),
        "label": label,
        # How often a link is listed, over two: from either side, repeats and all.
        "listed": sum(len(others) for others in neighbors.values()) // 2,
        "train": np.arange(train),
        "validation": np.arange(train, train + 500),
        "test": np.sort(place),
    }
```

## Read the three citation networks { .nb-cell }

```python
# @name Read the three citation networks
# @fetch citeseer_papers https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.citeseer.allx
# @fetch citeseer_classes https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.citeseer.ally
# @fetch citeseer_test_papers https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.citeseer.tx
# @fetch citeseer_test_classes https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.citeseer.ty
# @fetch citeseer_links https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.citeseer.graph
# @fetch citeseer_test_index https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.citeseer.test.index
# @fetch cora_papers https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.cora.allx
# @fetch cora_classes https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.cora.ally
# @fetch cora_test_papers https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.cora.tx
# @fetch cora_test_classes https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.cora.ty
# @fetch cora_links https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.cora.graph
# @fetch cora_test_index https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.cora.test.index
# @fetch pubmed_papers https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.pubmed.allx
# @fetch pubmed_classes https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.pubmed.ally
# @fetch pubmed_test_papers https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.pubmed.tx
# @fetch pubmed_test_classes https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.pubmed.ty
# @fetch pubmed_links https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.pubmed.graph
# @fetch pubmed_test_index https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.pubmed.test.index
import pandas as pd

graphs = {
    "Citeseer": read_graph(
        citeseer_papers,
        citeseer_classes,
        citeseer_test_papers,
        citeseer_test_classes,
        citeseer_links,
        citeseer_test_index,
    ),
    "Cora": read_graph(
        cora_papers,
        cora_classes,
        cora_test_papers,
        cora_test_classes,
        cora_links,
        cora_test_index,
    ),
    "Pubmed": read_graph(
        pubmed_papers,
        pubmed_classes,
        pubmed_test_papers,
        pubmed_test_classes,
        pubmed_links,
        pubmed_test_index,
    ),
}
PAPER_LINKS = {"Citeseer": 4732, "Cora": 5429, "Pubmed": 44338}
statistics = pd.DataFrame(
    [
        {
            "dataset": name,
            "papers": len(g["label"]),
            "words": g["words"].shape[1],
            "classes": g["label"].max() + 1,
            "links": sp.triu(g["links"], 1).nnz,
            "links_listed": g["listed"],
            "links_in_paper": PAPER_LINKS[name],
            "to_itself": int(g["links"].diagonal().sum()),
            "without_words": int((np.asarray(g["words"].sum(1)).ravel() == 0).sum()),
            "labels_to_train": len(g["train"]),
        }
        for name, g in graphs.items()
    ]
)
statistics
```

**Output**

| dataset | papers | words | classes | links | links_listed | links_in_paper | to_itself | without_words | labels_to_train |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Citeseer | 3327 | 3703 | 6 | 4552 | 4732 | 4732 | 124 | 15 | 120 |
| Cora | 2708 | 1433 | 7 | 5278 | 5429 | 5429 | 0 | 0 | 140 |
| Pubmed | 19717 | 500 | 3 | 44324 | 44338 | 44338 | 3 | 0 | 60 |

## The data

Each paper is a node: which words it holds, its field, and its citations, read as links that
go both ways. The training set has 20 papers a field. Another 500 say when to stop, and
1,000 are the test.

The paper takes its table of link counts from an earlier one. Half the length of the
published lists gives exactly those counts. The lists name some links twice, and some papers
as citing themselves; `links` counts each pair of different papers once.

## The model

A layer replaces what each paper holds with an average over itself and its neighbors, and
then mixes the result with weights it learns. Two layers let a paper see two links away. The
seven models below differ in that average alone, and the last of them has no links at all.

## The model { .nb-cell }

```python
# @name The model
# Two layers of "average what your neighbors hold, then mix": equation 9 of the paper, with
# its gradient written out, so that NumPy and SciPy are all it takes.
from scipy.sparse.linalg import eigsh

KEEP = 0.5  # dropout keeps half
HIDDEN = 16
DECAY = 5e-4  # L2, on the first layer
STEP = 0.01  # Adam's


def normalized(links):
    """D^-1/2 A D^-1/2: a link counts for less between papers with many."""
    degree = np.asarray(links.sum(1)).ravel()
    scale = sp.diags(np.divide(1, np.sqrt(degree), out=np.zeros_like(degree), where=degree > 0))
    return sp.csr_matrix(scale @ links @ scale, dtype=np.float32)


def propagation(links, model):
    """The matrices each layer multiplies by: the rows of the paper's Table 3."""
    own = sp.identity(links.shape[0], dtype=np.float32, format="csr")
    if model == "Renormalization trick":
        return [normalized(links + own)]
    if model == "Multi-layer perceptron":
        return [own]
    neighbors = normalized(links)
    if model == "1st-order term only":
        return [neighbors]
    if model == "Single parameter":
        return [sp.csr_matrix(own + neighbors)]
    if model == "1st-order model":
        return [own, neighbors]
    # Chebyshev polynomials of the graph's Laplacian, scaled to lie in [-1, 1].
    laplacian = own - neighbors
    top = eigsh(laplacian, 1, which="LM", return_eigenvectors=False)[0]
    scaled = sp.csr_matrix(2 / top * laplacian - own, dtype=np.float32)
    terms = [own, scaled]
    for _ in range(2, int(model[-1]) + 1):
        terms.append(sp.csr_matrix(2 * scaled @ terms[-1] - terms[-2]))
    return terms


def reach(matrices, words, papers):
    """What the answer for *papers* depends on: two steps of links, and no further."""
    near = np.unique(np.concatenate([m[papers].indices for m in matrices]))
    far = np.unique(np.concatenate([m[near].indices for m in matrices]))
    return [m[near][:, far] for m in matrices], [m[papers][:, near] for m in matrices], words[far]


def softmax(z):
    z = np.exp(z - z.max(1, keepdims=True))
    return z / z.sum(1, keepdims=True)


def layer(matrices, values, weights):
    return sum(m @ (values @ w) for m, w in zip(matrices, weights, strict=True))


def train(words, matrices, label, split, seed):
    """Train once: the percent of the test papers it gets right, and the epochs it took."""
    random = np.random.default_rng(seed)
    n, classes = len(matrices), label.max() + 1
    shapes = [(words.shape[1], HIDDEN)] * n + [(HIDDEN, classes)] * n
    weights = [
        random.uniform(-1, 1, s).astype(np.float32) * np.float32(np.sqrt(6 / sum(s)))
        for s in shapes
    ]
    mean, square = ([np.zeros_like(w) for w in weights] for _ in range(2))
    learn, check, test = (reach(matrices, words, papers) for papers in split)
    truth, held = label[split[0]], label[split[1]]

    def dropout(shape):
        return (random.random(shape, dtype=np.float32) < KEEP) / np.float32(KEEP)

    def answer(first, second, inputs):
        return layer(second, np.maximum(layer(first, inputs, weights[:n]), 0), weights[n:])

    losses = []
    for epoch in range(1, 201):
        first, second, inputs = learn
        kept = inputs.copy()
        kept.data = kept.data * dropout(kept.nnz)
        hidden = np.maximum(layer(first, kept, weights[:n]), 0)
        mask = dropout(hidden.shape)
        error = softmax(layer(second, hidden * mask, weights[n:]))
        error[np.arange(len(truth)), truth] -= 1
        sent = [m.T @ (error / len(truth)) for m in second]
        back = sum(s @ w.T for s, w in zip(sent, weights[n:], strict=True)) * mask * (hidden > 0)
        slopes = [kept.T @ (m.T @ back) + DECAY * w for m, w in zip(first, weights, strict=False)]
        slopes += [(hidden * mask).T @ s for s in sent]
        rate = np.float32(STEP * np.sqrt(1 - 0.999**epoch) / (1 - 0.9**epoch))
        for i, slope in enumerate(slopes):
            mean[i] = 0.9 * mean[i] + 0.1 * slope
            square[i] = 0.999 * square[i] + 0.001 * slope**2
            weights[i] = weights[i] - rate * mean[i] / (np.sqrt(square[i]) + 1e-8)

        chance = softmax(answer(*check))[np.arange(len(held)), held]
        decay = DECAY / 2 * sum((w**2).sum() for w in weights[:n])
        losses.append(decay - np.log(chance + 1e-30).mean())
        # As in the authors' code. The paper's text says it a little differently.
        if epoch > 11 and losses[-1] > np.mean(losses[-11:-1]):
            break
    return 100 * (answer(*test).argmax(1) == label[split[2]]).mean(), epoch
```

## Seven models, three networks, two ways to split

Every model trains ten times on the paper's split and ten times on random ones of the same
size. The paper's own model gets 100 random splits.

Training stops early by the rule in the
[authors' code](https://github.com/tkipf/gcn): when the validation loss is above its average
over the last ten epochs. The paper says it in other words, "if the validation loss does not
decrease for 10 consecutive epochs". On Citeseer the rule now and then stops a run after a
dozen epochs, before it has learned anything. *Runs that gave up* counts them.

## Train the seven models { .nb-cell }

```python
# @name Train the seven models
# @timeout 1800
import os
from concurrent.futures import ThreadPoolExecutor

RUNS = 10  # for each model, network and way to split
SPLITS = 100  # random splits for the paper's own model, which the headline rests on
GCN = "Renormalization trick"
MODELS = [
    "Chebyshev filter, K=3",
    "Chebyshev filter, K=2",
    "1st-order model",
    "Single parameter",
    "Renormalization trick",
    "1st-order term only",
    "Multi-layer perceptron",
]


def random_split(label, seed):
    """As many papers as the paper's split has, drawn at random: 20 a class, 500, and 1,000."""
    order = np.random.default_rng([seed, 1]).permutation(np.flatnonzero(label >= 0))
    learn = np.concatenate([order[label[order] == c][:20] for c in range(label.max() + 1)])
    others = order[~np.isin(order, learn)]
    return learn, others[:500], others[500:1500]


def one_run(job):
    model, name, split, seed = job
    g = graphs[name]
    papers = (
        random_split(g["label"], seed)
        if split == "random"
        else (g["train"], g["validation"], g["test"])
    )
    return *job, *train(g["words"], matrices[name, model], g["label"], papers, seed)


matrices = {(d, m): propagation(g["links"], m) for d, g in graphs.items() for m in MODELS}
jobs = [
    (model, name, split, seed)
    for seed in range(RUNS)
    for split in ("the paper's", "random")
    for name in graphs
    for model in MODELS
]
jobs += [(GCN, name, "random", seed) for seed in range(RUNS, SPLITS) for name in graphs]
with ThreadPoolExecutor(os.cpu_count()) as pool:
    results = list(pool.map(one_run, jobs))
runs = pd.DataFrame(results, columns=["model", "dataset", "split", "seed", "accuracy", "epochs"])
runs
```

**Output**

| model | dataset | split | seed | accuracy | epochs |
| --- | --- | --- | --- | --- | --- |
| Chebyshev filter, K=3 | Citeseer | the paper's | 0 | 70.1 | 104 |
| Chebyshev filter, K=2 | Citeseer | the paper's | 0 | 69.1 | 129 |
| 1st-order model | Citeseer | the paper's | 0 | 71.1 | 200 |
| Single parameter | Citeseer | the paper's | 0 | 69.7 | 125 |
| Renormalization trick | Citeseer | the paper's | 0 | 71.5 | 192 |
| 1st-order term only | Citeseer | the paper's | 0 | 68.5 | 200 |
| Multi-layer perceptron | Citeseer | the paper's | 0 | 35.3 | 25 |
| Chebyshev filter, K=3 | Cora | the paper's | 0 | 77.6 | 61 |

*…showing 8 of 690 rows*

## Table 2: the model's scores { .nb-cell }

```python
# @name Table 2: the model's scores
PAPER_TABLE_2 = pd.DataFrame(
    {
        "paper": {"Citeseer": 70.3, "Cora": 81.5, "Pubmed": 79.0},
        "paper_random": {"Citeseer": 67.9, "Cora": 80.1, "Pubmed": 78.9},
        "paper_give_or_take": {"Citeseer": 0.5, "Cora": 0.5, "Pubmed": 0.7},
        # The best of the six methods the paper compares with.
        "best_before": {"Citeseer": 69.1, "Cora": 75.7, "Pubmed": 77.2},
    }
)
gcn_runs = runs[runs["model"] == GCN].set_index("dataset")
same_split, any_split = (
    gcn_runs.loc[gcn_runs["split"] == split, "accuracy"] for split in ("the paper's", "random")
)
here = same_split.groupby("dataset").mean()
headline = PAPER_TABLE_2.assign(
    here=here,
    here_random=any_split.groupby("dataset").mean(),
    here_give_or_take=any_split.groupby("dataset").sem(),
    lowest_random=any_split.groupby("dataset").min(),
    highest_random=any_split.groupby("dataset").max(),
    random_below_here_pct=100
    * (any_split < here.reindex(any_split.index)).groupby("dataset").mean(),
)[
    [
        "best_before",
        "paper",
        "here",
        "paper_random",
        "paper_give_or_take",
        "here_random",
        "here_give_or_take",
        "lowest_random",
        "highest_random",
        "random_below_here_pct",
    ]
].round(1)
headline = headline.rename_axis("dataset").reset_index()
headline
```

**Output**

| dataset | best_before | paper | here | paper_random | paper_give_or_take | here_random | here_give_or_take | lowest_random | highest_random | random_below_here_pct |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Citeseer | 69.1 | 70.3 | 70.7 | 67.9 | 0.5 | 67.3 | 0.7 | 19.4 | 72.7 | 87 |
| Cora | 75.7 | 81.5 | 81.6 | 80.1 | 0.5 | 79.6 | 0.2 | 75.2 | 84.5 | 90 |
| Pubmed | 77.2 | 79 | 78.9 | 78.9 | 0.7 | 77.8 | 0.2 | 71.4 | 82.7 | 68 |

## Runs that gave up { .nb-cell }

```python
# @name Runs that gave up
stalled = (
    runs.assign(gave_up=runs["epochs"] < 20)
    .groupby("dataset")
    .agg(runs=("gave_up", "size"), gave_up=("gave_up", "sum"))
    .join(
        runs[runs["epochs"] < 20]
        .groupby("dataset")["accuracy"]
        .mean()
        .round(1)
        .rename("their_score")
    )
    .reset_index()
)
stalled
```

**Output**

| dataset | runs | gave_up | their_score |
| --- | --- | --- | --- |
| Citeseer | 230 | 3 | 32.6 |
| Cora | 230 | 0 |  |
| Pubmed | 230 | 0 |  |

## Table 3: seven ways to pass words along links { .nb-cell }

```python
# @name Table 3: seven ways to pass words along links
PAPER_TABLE_3 = pd.DataFrame(
    {
        "Citeseer": [69.8, 69.6, 68.3, 69.3, 70.3, 68.7, 46.5],
        "Cora": [79.5, 81.2, 80.0, 79.2, 81.5, 80.5, 55.1],
        "Pubmed": [74.4, 73.8, 77.5, 77.4, 79.0, 77.8, 71.4],
    },
    index=[
        "Chebyshev filter, K=3",
        "Chebyshev filter, K=2",
        "1st-order model",
        "Single parameter",
        "Renormalization trick",
        "1st-order term only",
        "Multi-layer perceptron",
    ],
).reindex(MODELS)  # a model of your own has no score in the paper
averages = (
    runs[runs["split"] == "the paper's"]
    .pivot_table(index="model", columns="dataset", values="accuracy")
    .loc[MODELS]
)
columns = {}
for name in PAPER_TABLE_3:
    columns[f"{name}_paper"] = PAPER_TABLE_3[name]
    columns[f"{name}_here"] = averages[name].round(1)
table_3 = pd.DataFrame(columns).rename_axis("model").reset_index()
table_3
```

**Output**

| model | Citeseer_paper | Citeseer_here | Cora_paper | Cora_here | Pubmed_paper | Pubmed_here |
| --- | --- | --- | --- | --- | --- | --- |
| Chebyshev filter, K=3 | 69.8 | 69.7 | 79.5 | 79.2 | 74.4 | 74.1 |
| Chebyshev filter, K=2 | 69.6 | 69.5 | 81.2 | 81.8 | 73.8 | 74.6 |
| 1st-order model | 68.3 | 70.6 | 80 | 80 | 77.5 | 78 |
| Single parameter | 69.3 | 69.4 | 79.2 | 79.2 | 77.4 | 77.4 |
| Renormalization trick | 70.3 | 70.7 | 81.5 | 81.6 | 79 | 78.9 |
| 1st-order term only | 68.7 | 68.7 | 80.5 | 80.4 | 77.8 | 77.7 |
| Multi-layer perceptron | 46.5 | 45.8 | 55.1 | 55.8 | 71.4 | 71.5 |

## Which papers you train on

The paper's 100 runs differ in their random starting weights, and all use one split. That
says how much the start matters, and nothing about the split. The same model on random
splits varies about three times as much, so a lead of a point on one split may belong to the
split.

Below, all models get the same ten random splits, and each split is a contest between them.
`give_or_take` is two standard errors: where it is larger than `ahead_by`, ten splits do not
settle which model is better. More splits can: over 100 of them on Cora, the
renormalization trick is 1.1 points ahead of the Chebyshev filter with K=2, give or take
0.4, though on the paper's split the two are even.

## Does the best model stay the best on other splits? { .nb-cell }

```python
# @name Does the best model stay the best on other splits?
by_split = runs[(runs["split"] == "random") & (runs["seed"] < RUNS)].pivot(
    index=["dataset", "seed"], columns="model", values="accuracy"
)
# Every model gets the same splits, so what a split does to all of them drops out.
ahead = -by_split.drop(columns=GCN).sub(by_split[GCN], axis=0)
leads = pd.concat(
    {
        "ahead_by": ahead.groupby("dataset").mean().round(1).stack(),
        "give_or_take": (2 * ahead.groupby("dataset").sem()).round(1).stack(),
        "splits_won": (ahead > 0).groupby("dataset").sum().stack(),
    },
    axis=1,
).reset_index()
leads
```

**Output**

| dataset | model | ahead_by | give_or_take | splits_won |
| --- | --- | --- | --- | --- |
| Citeseer | 1st-order model | -0.1 | 0.9 | 4 |
| Citeseer | 1st-order term only | 1 | 0.4 | 9 |
| Citeseer | Chebyshev filter, K=2 | -0.2 | 0.6 | 4 |
| Citeseer | Chebyshev filter, K=3 | 0.3 | 0.6 | 6 |
| Citeseer | Multi-layer perceptron | 22 | 7.4 | 10 |
| Citeseer | Single parameter | 1.3 | 0.5 | 9 |
| Cora | 1st-order model | 2.2 | 0.8 | 10 |
| Cora | 1st-order term only | 1.5 | 0.6 | 9 |

*…showing 8 of 18 rows*

## The paper's split, and any other { .nb-cell }

```python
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
```

![cell output](https://bearingresearch.com/strata/dev/assets/examples/runs/graph_convolution-1.webp)

## The paper's sentences

Each verdict is the result of a comparison in the cell below, so it follows the numbers
upstream. "In part" means on some of the three networks, or by one of two ways to count.

Not checked: the fourth data set, NELL, whose files are not in the same place; training
times; and the paper's appendix on deeper networks.

## What the paper says, checked { .nb-cell }

```python
# @name What the paper says, checked
VERDICTS = {True: "holds", None: "in part", False: "does not hold"}


def verdict(marks):
    """One mark for each network, as one word."""
    return VERDICTS[True if all(marks) else None if any(marks) else False]


def each(values, digits=1):
    return ", ".join(f"{name} {value:,.{digits}f}" for name, value in values.items())


scores = headline.set_index("dataset")
error = np.hypot(scores["here_give_or_take"], scores["paper_give_or_take"])
lead = averages.loc[GCN] - averages.drop(index=GCN).max()
links_help = averages.loc[GCN] - averages.loc["Multi-layer perceptron"]
links = statistics.set_index("dataset")

claims = pd.DataFrame(
    [
        (
            "It gets 70.3% of Citeseer, 81.5% of Cora and 79.0% of Pubmed right",
            each(scores["here"]),
            verdict((scores["here"] - scores["paper"]).abs() < 1),
        ),
        (
            "On random splits it gets 67.9%, 80.1% and 78.9%",
            each(scores["here_random"]),
            verdict((scores["here_random"] - scores["paper_random"]).abs() < 2 * error),
        ),
        (
            "It beats the earlier methods by a significant margin",
            each(scores["here"] - scores["best_before"]) + " points ahead of the best of them",
            verdict(scores["here"] - scores["best_before"] > 1),
        ),
        (
            "The renormalization trick does best of the seven models",
            each(lead) + " points ahead of the next",
            # Half a point is what ten runs on one split can tell apart.
            verdict(lead > 0.5),
        ),
        (
            "Without the links, the same network does far worse",
            each(links_help) + " points",
            verdict(links_help > 5),
        ),
        (
            "The networks have 4,732, 5,429 and 44,338 links",
            each(links["links"], 0) + " once repeats and papers citing themselves are left out",
            verdict(
                [(links[c] == links["links_in_paper"]).all() for c in ("links", "links_listed")]
            ),
        ),
    ],
    columns=["the paper says", "here", "verdict"],
)
claims
```

**Output**

| the paper says | here | verdict |
| --- | --- | --- |
| It gets 70.3% of Citeseer, 81.5% of Cora and 79.0% of Pubmed right | Citeseer 70.7, Cora 81.6, Pubmed 78.9 | holds |
| On random splits it gets 67.9%, 80.1% and 78.9% | Citeseer 67.3, Cora 79.6, Pubmed 77.8 | holds |
| It beats the earlier methods by a significant margin | Citeseer 1.6, Cora 5.9, Pubmed 1.7 points ahead of the best of them | holds |
| The renormalization trick does best of the seven models | Citeseer 0.1, Cora -0.1, Pubmed 1.0 points ahead of the next | in part |
| Without the links, the same network does far worse | Citeseer 24.9, Cora 25.9, Pubmed 7.5 points | holds |
| The networks have 4,732, 5,429 and 44,338 links | Citeseer 4,552, Cora 5,278, Pubmed 44,324 once repeats and papers citing themselves are left out | in part |

## Use it

- **Your own graph.** `train` takes a sparse matrix of what each node holds, the matrices
  from `propagation`, a label for each node, and three lists of nodes: training, validation
  and test.
- **Another model.** Add a branch to `propagation` and its name to `MODELS`.
- **More splits.** Raise `RUNS` for a closer contest between the models.
- **Cite the paper** for the ideas: Kipf and Welling, *Semi-Supervised Classification with
  Graph Convolutional Networks*, ICLR 2017. Cite this notebook for the check.

*Data: the Citeseer, Cora and Pubmed networks of Sen et al. (2008), as prepared by Yang,
Cohen and Salakhutdinov for* Revisiting Semi-Supervised Learning with Graph Embeddings
*(ICML 2016) and published in their [planetoid](https://github.com/kimiyoung/planetoid)
repository.*

---

## About this example

### What came out

| Test papers right | Citeseer | Cora | Pubmed |
|---|---|---|---|
| The paper | 70.3% | 81.5% | 79.0% |
| Here, same split | 70.7% | 81.6% | 78.9% |
| The paper, 10 random splits | 67.9% | 80.1% | 78.9% |
| Here, 100 random splits | 67.3% | 79.6% | 77.8% |

- **The split is a kind one.** Later work kept using this paper's split. On Cora, 90 of 100
  random splits give a lower score; on Citeseer 87 and on Pubmed 68. That one split can
  mislead is known ([Shchur et al., 2018](https://arxiv.org/abs/1811.05868)); this shows it
  on the paper itself.
- **The best of seven models is less clear than it looks.** The paper's renormalization
  trick leads its Table 3 on all three networks. Here it leads on Pubmed, and another model
  does as well on Citeseer and Cora.
- **The link counts take in repeats.** Citeseer has 4,552 links between two different
  papers, and the paper's table says 4,732.

### What it shows

- **`# @fetch`.** Eighteen files, each recorded by address and digest.
- **Opening someone else's pickles.** A pickle can run code as it opens. `planetoid.py`
  reads sparse matrices, arrays and lists, and refuses anything else.
- **Caching.** The 690 training runs are one stored result. Change a table or the figure and
  nothing trains again.

### Data

The Citeseer, Cora and Pubmed networks of Sen et al. (2008), as prepared by Yang, Cohen and
Salakhutdinov (ICML 2016): <https://github.com/kimiyoung/planetoid>.
