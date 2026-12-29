# @name The same curve on the paper's networks
def fit_curve(confidence, right):
    """How often answers are right at each confidence, never falling as it grows."""
    level, place, count = np.unique(confidence, return_inverse=True, return_counts=True)
    return level, isotonic_regression(np.bincount(place, right) / count, weights=count).x


curve_ece = {}
for name, parts in answers.items():
    curve = fit_curve(*top_answer(*parts["validation"]))
    confidence, right = fixed[name, "Uncalibrated"]
    curve_ece[name] = calibration_error(np.interp(confidence, *curve), right)
both = here_ece[["Uncalibrated", "Temp. scaling"]].assign(curve=curve_ece)
both.columns = ["as_trained", "temperature", "curve"]
both.round(2).reset_index()
