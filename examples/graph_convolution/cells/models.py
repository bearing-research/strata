# @name Table 3: seven ways to pass words along links
PAPER_TABLE_3 = pd.DataFrame(
    {
        "Citeseer": [69.8, 69.6, 68.3, 69.3, 70.3, 68.7, 46.5],
        "Cora": [79.5, 81.2, 80.0, 79.2, 81.5, 80.5, 55.1],
        "Pubmed": [74.4, 73.8, 77.5, 77.4, 79.0, 77.8, 71.4],
    },
    index=[
        "Chebyshev filter, K=3",
        "Chebyshev filter, K=2",
        "1st-order model",
        "Single parameter",
        "Renormalization trick",
        "1st-order term only",
        "Multi-layer perceptron",
    ],
).reindex(MODELS)  # a model of your own has no score in the paper
averages = (
    runs[runs["split"] == "the paper's"]
    .pivot_table(index="model", columns="dataset", values="accuracy")
    .loc[MODELS]
)
columns = {}
for name in PAPER_TABLE_3:
    columns[f"{name}_paper"] = PAPER_TABLE_3[name]
    columns[f"{name}_here"] = averages[name].round(1)
table_3 = pd.DataFrame(columns).rename_axis("model").reset_index()
table_3
