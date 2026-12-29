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
