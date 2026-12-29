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
