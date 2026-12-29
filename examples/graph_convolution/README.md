# Graph convolutional networks, rebuilt

*Semi-Supervised Classification with Graph Convolutional Networks* (Kipf and Welling, ICLR
2017, [arXiv:1609.02907](https://arxiv.org/abs/1609.02907)), written out in NumPy, trained on
the same three citation networks, and checked against the paper's two main tables.

The first run downloads about 10 MB from GitHub. Training takes about four minutes on four
cores.

## What came out

| Test papers right | Citeseer | Cora | Pubmed |
|---|---|---|---|
| The paper | 70.3% | 81.5% | 79.0% |
| Here, same split | 70.7% | 81.6% | 78.9% |
| The paper, 10 random splits | 67.9% | 80.1% | 78.9% |
| Here, 100 random splits | 67.3% | 79.6% | 77.8% |

- **The split is a kind one.** Later work kept using this paper's split. On Cora, 90 of 100
  random splits give a lower score; on Citeseer 87 and on Pubmed 68. That one split can
  mislead is known ([Shchur et al., 2018](https://arxiv.org/abs/1811.05868)); this shows it
  on the paper itself.
- **The best of seven models is less clear than it looks.** The paper's renormalization
  trick leads its Table 3 on all three networks. Here it leads on Pubmed, and another model
  does as well on Citeseer and Cora.
- **The link counts take in repeats.** Citeseer has 4,552 links between two different
  papers, and the paper's table says 4,732.

## What it shows

- **`# @fetch`.** Eighteen files, each recorded by address and digest.
- **Opening someone else's pickles.** A pickle can run code as it opens. `planetoid.py`
  reads sparse matrices, arrays and lists, and refuses anything else.
- **Caching.** The 690 training runs are one stored result. Change a table or the figure and
  nothing trains again.

## Data

The Citeseer, Cora and Pubmed networks of Sen et al. (2008), as prepared by Yang, Cohen and
Salakhutdinov (ICML 2016): <https://github.com/kimiyoung/planetoid>.
