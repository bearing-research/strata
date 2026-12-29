# @name Table 1: calibration error, the paper's and here
# ECE in percent, in the order of METHODS.
PAPER_TABLE_1 = {
    "Birds, ResNet-50": [9.19, 4.34, 5.22, 4.12, 1.85, 3.0, 21.13],
    "CIFAR-10, ResNet-110": [4.6, 0.58, 0.81, 0.54, 0.83, 0.88, 1.0],
    "CIFAR-10, ResNet-110 (SD)": [4.12, 0.67, 1.11, 0.9, 0.6, 0.64, 0.72],
    "CIFAR-10, Wide ResNet-32": [4.52, 0.72, 1.08, 0.74, 0.54, 0.6, 0.72],
    "CIFAR-10, DenseNet-40": [3.28, 0.44, 0.61, 0.81, 0.33, 0.41, 0.41],
    "CIFAR-10, LeNet-5": [3.02, 1.56, 1.85, 1.59, 0.93, 1.15, 1.16],
    "CIFAR-100, ResNet-110": [16.53, 2.66, 4.99, 5.46, 1.26, 1.32, 25.49],
    "CIFAR-100, ResNet-110 (SD)": [12.67, 2.46, 4.16, 3.58, 0.96, 0.9, 20.09],
    "CIFAR-100, Wide ResNet-32": [15.0, 3.01, 5.85, 5.77, 2.32, 2.57, 24.44],
    "CIFAR-100, DenseNet-40": [10.37, 2.68, 4.51, 3.59, 1.18, 1.09, 21.87],
    "CIFAR-100, LeNet-5": [4.85, 6.48, 2.35, 3.77, 2.02, 2.09, 13.24],
    "SVHN, ResNet-152 (SD)": [0.44, 0.14, 0.28, 0.22, 0.17, 0.27, 0.17],
}
paper_ece = pd.DataFrame.from_dict(PAPER_TABLE_1, orient="index", columns=list(METHODS))
here_ece = scores.pivot(index="network", columns="method", values="ece")
here_ece = here_ece.loc[list(answers), list(METHODS)]
table_1 = pd.concat({"paper": paper_ece, "here": here_ece}, axis=1).swaplevel(axis=1)
table_1 = table_1[[(m, who) for m in METHODS for who in ("paper", "here")]].round(2)
table_1.columns = [f"{method}, {who}" for method, who in table_1.columns]
table_1 = table_1.rename_axis("network").reset_index()
table_1
