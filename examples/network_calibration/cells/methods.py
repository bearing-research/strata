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
