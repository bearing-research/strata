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
