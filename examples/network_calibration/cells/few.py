# @name How many labelled images does it take?
rng = np.random.default_rng(0)
SIZES = (50, 100, 200, 500, 1000, 2000)
few = []
for name, parts in answers.items():
    (said, label), (test, test_label) = parts["validation"], parts["test"]
    for size in SIZES:
        for draw in range(20):
            some = rng.choice(len(label), size, replace=False)
            after = softmax(logits(test) / fit_temperature(said[some], label[some]), axis=1)
            error = calibration_error(*top_answer(after, test_label))
            few.append({"network": name, "images": size, "draw": draw, "ece": error})
few = pd.DataFrame(few)
left = few.groupby(["network", "images"])["ece"].mean().unstack().loc[list(answers)]
left.insert(0, "none", here_ece["Uncalibrated"])
left["all"] = here_ece["Temp. scaling"]
left.round(2).reset_index()
