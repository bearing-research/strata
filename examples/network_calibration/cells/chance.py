# @name What a perfectly calibrated network would score
rng = np.random.default_rng(0)
DRAWS = 500


def by_chance(confidence):
    """ECE of answers that are right exactly as often as they claim: only luck is left."""
    draws = [
        calibration_error(confidence, rng.random(len(confidence)) < confidence)
        for _ in range(DRAWS)
    ]
    return np.mean(draws), np.quantile(draws, 0.95)


chance = []
for name in answers:
    typical, high = by_chance(fixed[name, "Temp. scaling"][0])
    chance.append(
        {
            "network": name,
            "paper": paper_ece.loc[name, "Temp. scaling"],
            "here": here_ece.loc[name, "Temp. scaling"],
            "perfect": typical,
            "perfect_1_in_20": high,
        }
    )
chance = pd.DataFrame(chance)
chance.round(2)
