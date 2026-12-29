# @name Read the three citation networks
# @fetch citeseer_papers https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.citeseer.allx
# @fetch citeseer_classes https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.citeseer.ally
# @fetch citeseer_test_papers https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.citeseer.tx
# @fetch citeseer_test_classes https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.citeseer.ty
# @fetch citeseer_links https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.citeseer.graph
# @fetch citeseer_test_index https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.citeseer.test.index
# @fetch cora_papers https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.cora.allx
# @fetch cora_classes https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.cora.ally
# @fetch cora_test_papers https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.cora.tx
# @fetch cora_test_classes https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.cora.ty
# @fetch cora_links https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.cora.graph
# @fetch cora_test_index https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.cora.test.index
# @fetch pubmed_papers https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.pubmed.allx
# @fetch pubmed_classes https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.pubmed.ally
# @fetch pubmed_test_papers https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.pubmed.tx
# @fetch pubmed_test_classes https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.pubmed.ty
# @fetch pubmed_links https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.pubmed.graph
# @fetch pubmed_test_index https://raw.githubusercontent.com/kimiyoung/planetoid/master/data/ind.pubmed.test.index
import pandas as pd

graphs = {
    "Citeseer": read_graph(
        citeseer_papers,
        citeseer_classes,
        citeseer_test_papers,
        citeseer_test_classes,
        citeseer_links,
        citeseer_test_index,
    ),
    "Cora": read_graph(
        cora_papers,
        cora_classes,
        cora_test_papers,
        cora_test_classes,
        cora_links,
        cora_test_index,
    ),
    "Pubmed": read_graph(
        pubmed_papers,
        pubmed_classes,
        pubmed_test_papers,
        pubmed_test_classes,
        pubmed_links,
        pubmed_test_index,
    ),
}
PAPER_LINKS = {"Citeseer": 4732, "Cora": 5429, "Pubmed": 44338}
statistics = pd.DataFrame(
    [
        {
            "dataset": name,
            "papers": len(g["label"]),
            "words": g["words"].shape[1],
            "classes": g["label"].max() + 1,
            "links": sp.triu(g["links"], 1).nnz,
            "links_listed": g["listed"],
            "links_in_paper": PAPER_LINKS[name],
            "to_itself": int(g["links"].diagonal().sum()),
            "without_words": int((np.asarray(g["words"].sum(1)).ravel() == 0).sum()),
            "labels_to_train": len(g["train"]),
        }
        for name, g in graphs.items()
    ]
)
statistics
