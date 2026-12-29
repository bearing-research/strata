"""Make imagenet.csv from CalArena's ImageNet file (1.5 GB, CC BY 4.0).

    curl -LO https://huggingface.co/datasets/probkit/CalArena/resolve/c2d20acde32ad811aa0a86f7452e106213e29cf2/imagenet-multiclass.h5
    python condense_imagenet.py imagenet-multiclass.h5

For each network as trained, after temperature scaling, and after a rising curve on its
confidence: how many test images fall in each of 15 bins of confidence, how sure the network
is there, and how often it is right.
"""

import csv
import sys
from pathlib import Path

import h5py
import numpy as np
from scipy.optimize import isotonic_regression, minimize_scalar
from scipy.special import log_softmax

NETWORKS = {
    "ResNet-50": ("resnet50", 2015),
    "ResNet-152": ("resnet152", 2015),
    "DenseNet-161": ("densenet161", 2016),
    "ViT-B/16": ("vit", 2020),
    "BEiT-B/16": ("beit", 2021),
    "Swin-S3-B": ("swin", 2021),
    "ConvNeXt-B": ("convnext", 2022),
    "EVA-02-S/14": ("eva", 2023),
}
BINS = 15


def logits(said):
    return np.log(np.maximum(said, np.finfo(np.float32).tiny))


def fit_temperature(scores, label):
    rows = np.arange(len(label))

    def loss(log_t):
        return -log_softmax(scores / np.exp(log_t), axis=1)[rows, label].mean()

    return float(np.exp(minimize_scalar(loss, bounds=(-3, 3), method="bounded").x))


def top_answer(scores, label):
    """The network's confidence in its answer to each image, and whether it is right."""
    return np.exp(log_softmax(scores, axis=1).max(1)).astype(float), scores.argmax(1) == label


def fit_curve(confidence, right):
    """How often answers are right at each confidence, never falling as it grows."""
    level, place, count = np.unique(confidence, return_inverse=True, return_counts=True)
    return level, isotonic_regression(np.bincount(place, right) / count, weights=count).x


def in_bins(confidence, right):
    place = np.clip(np.ceil(confidence * BINS).astype(int) - 1, 0, BINS - 1)
    count = np.bincount(place, minlength=BINS)
    share = 1 / np.maximum(count, 1)
    sure = np.bincount(place, confidence, BINS) * share
    return zip(count, sure, np.bincount(place, right, BINS) * share, strict=True)


def fixes(validation, label, test, test_label):
    """The confidence in each test answer and whether it is right, for each way to fix it."""
    temperature = fit_temperature(validation, label)
    curve = fit_curve(*top_answer(validation, label))
    confidence, right = top_answer(test, test_label)
    yield "none", 1, confidence, right
    yield "temperature", temperature, *top_answer(test / temperature, test_label)
    yield "curve", 1, np.interp(confidence, *curve), right


def main(path):
    with h5py.File(path) as file, open(Path(__file__).with_name("imagenet.csv"), "w") as out:
        table = csv.writer(out, lineterminator="\n")
        table.writerow(
            ["network", "year", "fix", "temperature", "bin", "images", "confidence", "right"]
        )
        for name, (key, year) in NETWORKS.items():
            group = file[f"imagenet/{key}"]
            validation, test = logits(group["probas_cal"][:]), logits(group["probas_test"][:])
            labels = group["labels_cal"][:], group["labels_test"][:]
            for fix, temperature, *top in fixes(validation, labels[0], test, labels[1]):
                for i, (count, sure, right) in enumerate(in_bins(*top)):
                    row = [name, year, fix, f"{temperature:.4f}", i, count]
                    table.writerow([*row, f"{sure:.6f}", f"{right:.6f}"])


if __name__ == "__main__":
    main(sys.argv[1])
