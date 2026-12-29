## Use it

- **Your own graph.** `train` takes a sparse matrix of what each node holds, the matrices
  from `propagation`, a label for each node, and three lists of nodes: training, validation
  and test.
- **Another model.** Add a branch to `propagation` and its name to `MODELS`.
- **More splits.** Raise `RUNS` for a closer contest between the models.
- **Cite the paper** for the ideas: Kipf and Welling, *Semi-Supervised Classification with
  Graph Convolutional Networks*, ICLR 2017. Cite this notebook for the check.

*Data: the Citeseer, Cora and Pubmed networks of Sen et al. (2008), as prepared by Yang,
Cohen and Salakhutdinov for* Revisiting Semi-Supervised Learning with Graph Embeddings
*(ICML 2016) and published in their [planetoid](https://github.com/kimiyoung/planetoid)
repository.*
