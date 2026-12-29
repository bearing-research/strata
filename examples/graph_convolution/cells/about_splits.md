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
