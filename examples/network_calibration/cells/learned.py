# @name What the two scalings learn
learned = []
for name, parts in answers.items():
    said, label = parts["validation"]
    weights, _ = fit_scaling(said, label, matrix=False)
    learned.append(
        {
            "network": name,
            "temperature": fit_temperature(said, label),
            # Vector scaling multiplies, so one over its weight is a class's temperature.
            "lowest_class_temperature": 1 / weights.max(),
            "highest_class_temperature": 1 / weights.min(),
        }
    )
learned = pd.DataFrame(learned)
learned.round(2)
