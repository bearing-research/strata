## How low can it go?

Even a perfectly calibrated network does not score zero: 10,000 images are a sample, and the
bins come out a little off by luck. So take each network's confidences after temperature
scaling, pretend they are exactly right, and draw who is right 500 times. *Perfect* is the
usual score of such a network, and one draw in 20 goes above *perfect_1_in_20*.
