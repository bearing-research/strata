# On calibration of modern neural networks, rebuilt

*On Calibration of Modern Neural Networks* (Guo, Pleiss, Sun and Weinberger, ICML 2017,
[arXiv:1706.04599](https://arxiv.org/abs/1706.04599)): is a network that says it is 90% sure
right nine times in ten? The paper's measure and its six fixes, written out in NumPy and
SciPy, checked against its main table, and then tried on networks from up to 2023.

The first run downloads 39 MB from Hugging Face. The rest takes about two minutes on four
cores.

## What came out

Calibration error (ECE), as trained and after temperature scaling:

| | The paper | Here |
|---|---|---|
| CIFAR-10, ResNet-110 | 4.6% to 0.8% | 4.8% to 1.1% |
| CIFAR-100, ResNet-110 | 16.5% to 1.3% | 18.5% to 2.4% |
| CIFAR-100, Wide ResNet-32 | 15.0% to 2.3% | 18.8% to 1.5% |
| ImageNet, ResNet-152 | 5.5% to 1.9% | 6.5% to 2.1% |
| ImageNet, DenseNet-161 | 6.3% to 2.0% | 5.7% to 1.9% |
| ImageNet, ConvNeXt-B (2022) | | 9.4% to 2.3% |

- **Fifty labelled images do most of the work.** The paper learns the temperature from about
  5,000. With 50, the average error on CIFAR-100 is already down to 3 to 4%.
- **Most of the paper's best results are as low as luck allows.** A perfectly calibrated
  network scores 0.5 to 1% on 10,000 images, and nine of the paper's twelve results are no
  higher than such a network would get.
- **Newer networks are off in other ways.** Of the four from 2021 on, three are less sure
  than they should be, by 5 to 9 points, and Swin is too sure of hard images and not sure
  enough of easy ones. One temperature leaves 2 to 4%. A rising curve, learned from the same
  images, leaves about 1%. That newer networks can be under-confident was reported by
  [Minderer et al. (2021)](https://arxiv.org/abs/2106.07998) and
  [Hekler et al. (2025)](https://arxiv.org/abs/2506.09593).

## What it shows

- **`# @fetch`.** One file, pinned to a revision and recorded by address and digest.
- **`# @mount` with a relative path.** `data/imagenet.csv` ships with the notebook, next to
  the script that made it from a 1.5 GB file.
- **A live control.** Move the temperature and watch the network become less sure.
- **Caching.** The 84 fits are one stored result. Change a figure and nothing fits again.

## Data

[CalArena](https://huggingface.co/datasets/probkit/CalArena) (Berta, Holzmüller, Bach and
Jordan, 2026, CC BY 4.0), which republishes the answers of networks trained by
[Kull et al. (2019)](https://github.com/markus93/NN_calibration) and collected by
[Hekler et al. (2025)](https://zenodo.org/records/15229730).
