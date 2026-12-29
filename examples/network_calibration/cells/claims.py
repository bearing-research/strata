# @name What the paper says, checked
VERDICTS = {True: "holds", None: "in part", False: "does not hold"}


def verdict(marks):
    """One mark for each thing the sentence says, as one word."""
    marks = [bool(m) for m in marks]
    return VERDICTS[True if all(marks) else None if any(marks) else False]


def span(values, digits=1):
    return f"{values.min():.{digits}f} to {values.max():.{digits}f}"


ece, wrong = here_ece, scores.pivot(index="network", columns="method", values="error")
raw, cooled = ece["Uncalibrated"], ece["Temp. scaling"]
svhn = "SVHN, ResNet-152 (SD)"
many = [n for n in ece.index if n.startswith(("CIFAR-100", "Birds"))]
deep, small = "CIFAR-100, ResNet-110", "CIFAR-100, LeNet-5"
outcome = contest.groupby("against")["temperature_scaling_is"].value_counts().unstack(fill_value=0)
wins, losses = outcome["better"], outcome["worse"]
spread = learned["highest_class_temperature"] / learned["lowest_class_temperature"]
vector_gain = cooled - ece["Vector scaling"]
others = ["Isotonic", "BBQ"]
simplest = (ece[others].gt(ece["Hist. binning"], axis=0)).sum()
binning_cost = wrong["Hist. binning"] - wrong["Uncalibrated"]

claims = pd.DataFrame(
    [
        (
            "Most networks are off by 4 to 10%; SVHN's by less than 1%",
            f"{span(raw.drop(svhn))}%; SVHN's {raw[svhn]:.1f}%",
            verdict([*(raw.drop(svhn) > 4), raw[svhn] < 1]),
        ),
        (
            "An old, small LeNet is well calibrated and a deep ResNet is not",
            f"on CIFAR-100, LeNet-5 is off by {raw[small]:.1f}% and ResNet-110 by {raw[deep]:.1f}%",
            verdict([raw[small] < raw[deep], raw[small] < 5]),
        ),
        (
            "One number, the temperature, does better than every other fix on images",
            f"clearly better {wins.sum()} times of {len(contest)}, clearly worse {losses.sum()}",
            verdict(wins > len(ece) / 2),
        ),
        (
            "Temperature scaling leaves every answer as it was",
            "the error is the same on every network",
            verdict([wrong["Temp. scaling"].equals(wrong["Uncalibrated"].rename("Temp. scaling"))]),
        ),
        (
            "A temperature for each class comes out nearly the same for all, and no better",
            f"no better, but the highest is {span(spread)} times the lowest",
            verdict([vector_gain.max() < 0.5, spread.max() < 1.25]),
        ),
        (
            "Matrix scaling fails with a hundred classes or more",
            f"it leaves {span(ece.loc[many, 'Matrix scaling'])}% there",
            verdict([(ece.loc[many, "Matrix scaling"] > 5).all()]),
        ),
        (
            "The simplest binning does better than isotonic regression and BBQ",
            f"on {simplest['Isotonic']} and {simplest['BBQ']} of {len(ece)} networks",
            verdict(simplest > len(ece) / 2),
        ),
        (
            "Binning makes the network wrong more often",
            f"by up to {binning_cost.max():.1f} points; on {(binning_cost > 0).sum()} networks",
            verdict([(binning_cost > 0).sum() > len(ece) / 2]),
        ),
        (
            "Modern networks are too sure of themselves",
            f"on ImageNet, {(today['too_sure_by'] > 0).sum()} of {len(today)} are",
            verdict(today["too_sure_by"] > 0),
        ),
    ],
    columns=["the paper says", "here", "verdict"],
)
claims
