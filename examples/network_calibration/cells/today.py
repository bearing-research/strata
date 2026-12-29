# @name Nine years on: eight networks on ImageNet
# @mount shipped data ro
imagenet = pd.read_csv(shipped / "imagenet.csv")
# The paper's two rows on ImageNet: ECE as trained, and after temperature scaling.
PAPER_IMAGENET = pd.DataFrame(
    {"ResNet-152": [5.48, 1.86], "DenseNet-161": [6.28, 1.99]},
    index=["paper_ece", "paper_ece_temperature"],
).T


def sum_up(bins):
    share = bins["images"] / bins["images"].sum()
    gap = bins["confidence"] - bins["right"]
    return pd.Series(
        {
            "right": 100 * (share * bins["right"]).sum(),
            "sure": 100 * (share * bins["confidence"]).sum(),
            "ece": 100 * (share * gap.abs()).sum(),
        }
    )


by_fix = imagenet.groupby(["fix", "network"], sort=False)
summed = by_fix[["images", "confidence", "right"]].apply(sum_up)
trained = summed.loc["none"]
today = pd.DataFrame(
    {
        "year": by_fix["year"].first()["none"],
        "right": trained["right"],
        "sure": trained["sure"],
        "too_sure_by": trained["sure"] - trained["right"],
        "temperature": by_fix["temperature"].first()["temperature"],
        "ece": trained["ece"],
        "ece_temperature": summed.loc["temperature", "ece"],
        "ece_curve": summed.loc["curve", "ece"],
    }
)
today = today.join(PAPER_IMAGENET).rename_axis("network").reset_index()
today.round(2)
