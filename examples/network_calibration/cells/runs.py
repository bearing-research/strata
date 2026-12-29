# @name Fix every network every way
# @timeout 1800
import os
from concurrent.futures import ThreadPoolExecutor


def one_fix(job):
    name, method = job
    (said, label), (test, test_label) = (answers[name][part] for part in ("validation", "test"))
    return top_answer(METHODS[method](said, label, test), test_label)


jobs = [(name, method) for method in reversed(METHODS) for name in answers]
with ThreadPoolExecutor(os.cpu_count()) as pool:
    fixed = dict(zip(jobs, pool.map(one_fix, jobs), strict=True))
scores = pd.DataFrame(
    [
        {
            "network": name,
            "method": method,
            "ece": calibration_error(*fixed[name, method]),
            "error": 100 * (1 - fixed[name, method][1].mean()),
        }
        for name in answers
        for method in METHODS
    ]
)
scores
