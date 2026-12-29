## The paper's Table 1

Six fixes on twelve networks: every row of the paper's Table 1 on CIFAR-10, CIFAR-100, SVHN
and Birds. The networks are not the authors' own, but ones that Kull and others trained by
the same recipes in 2019, with the same number of images held out. Their two LeNets are much weaker than the paper's, so compare those rows with care.

Two settings are choices of this notebook, because the paper does not give them:

- **Histogram binning** cuts each class into 50 bins that hold equally many images. That
  comes closest to the paper on both calibration and errors.
- **Matrix scaling** stops after 100 rounds. With 10,100 numbers to learn from 5,000 images it
  never settles, and gets worse the longer it runs.
