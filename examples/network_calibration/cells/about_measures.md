## How sure, and how often right

Take every image a network is about 70% sure of. If it is well calibrated, it is right on 70%
of them. **ECE**, the paper's expected calibration error, sorts the answers into 15 bins by
confidence, takes the gap between sure and right in each, and averages over the answers. Zero
is best.

The paper then tries six fixes. All of them learn from a few thousand labelled images that
the network was not trained on, and none of them trains the network again.
