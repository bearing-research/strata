## Use it

- **Your own network.** Save what it says about labelled images it was not trained on, one
  row an image and one column a class. `fit_temperature` takes that and the labels.
- **Look before you fix.** `draw_reliability` shows whether a network is too sure, not sure
  enough, or both at once. If both, no temperature will do: try `fit_curve`.
- **Another fix.** Write it as a function like those in *The paper's six ways to fix it* and
  add it to `METHODS`.
- **Cite the paper** for the ideas: Guo, Pleiss, Sun and Weinberger, *On Calibration of Modern
  Neural Networks*, ICML 2017. Cite this notebook for the check.

*Data: [CalArena](https://huggingface.co/datasets/probkit/CalArena) (Berta, Holzmüller, Bach
and Jordan, 2026, CC BY 4.0), which republishes the answers of networks trained by
[Kull et al. (2019)](https://github.com/markus93/NN_calibration) and collected by
[Hekler et al. (2025)](https://zenodo.org/records/15229730).*
