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
