# Equality of Opportunity in Supervised Learning, rebuilt

Moritz Hardt, Eric Price and Nathan Srebro, NeurIPS 2016
([paper](https://arxiv.org/abs/1610.02413)). It won the NeurIPS Test of Time award in
December 2026.

The paper asks what it costs a lender to be fair, and gives two definitions people still
use. **Equal opportunity**: of the people who would repay, the same share gets the loan in
every group. **Equalized odds**: the same is also true of the people who would not repay.
It tries both on credit scores, and reports the profit each rule keeps.

This notebook rebuilds that credit score study from the tables the Federal Reserve
published, checks the paper's numbers, and then asks two things the paper does not.

**What came out**

- The four profit figures come out within 0.7 of a point of the paper's, and the eight
  statements checked here hold.
- The paper gives its sample as 301,536 people. The curves it uses describe the 174,047 of
  them with a score, an outcome and a known race. Counting everyone instead moves the
  largest cost by about 3 points.
- The cost depends on how people are grouped. When race is inferred from the neighborhood
  instead of Social Security records, equal opportunity costs 1.9% of profit rather than
  7.1%, and equalized odds, not demographic parity, becomes the dearest rule.

Press **Run All**. The first run downloads about 2.5 MB.
