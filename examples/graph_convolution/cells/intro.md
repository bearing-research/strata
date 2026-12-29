# Semi-Supervised Classification with Graph Convolutional Networks, rebuilt

Thomas Kipf and Max Welling, ICLR 2017 ([paper](https://arxiv.org/abs/1609.02907)).

Say you have thousands of papers, know the subject of 20 from each field, and know who cites
whom. What are the others about? The paper's answer is a small neural network in which every
paper looks at its own words and those of the papers it is linked to. Most later work on
learning from graphs builds on it or compares with it.

This notebook writes that network out in NumPy, trains it on the same three citation
networks, checks the paper's two main tables, and then asks how much they depend on which
papers were chosen for training and testing.

**What came out**

- The paper's scores come out within half a point. For the six other models in its Table 3,
  17 of 18 scores come out within one point.
- The split of the papers it uses, which later work kept using, is a kind one: on Cora, 90
  of 100 random splits give a lower score.
- The paper's own way to use the links leads on all three networks in its Table 3. Here it
  has a clear lead on Pubmed, and on Citeseer and Cora another model does as well.
- Citeseer and Cora have 3 to 4% fewer links than the paper's table says, because its count
  takes in repeats and papers that cite themselves.

That a single split can mislead is known:
[Shchur et al. (2018)](https://arxiv.org/abs/1811.05868) showed it for four later models.
Here it is on this one.

Press **Run All**. The first run downloads about 10 MB. Training takes about four minutes on
four cores.
