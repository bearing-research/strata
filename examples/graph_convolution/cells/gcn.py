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
