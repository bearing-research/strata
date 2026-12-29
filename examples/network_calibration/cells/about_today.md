## Do today's networks still do this?

The paper's networks are from 2015 to 2017. The same check on ImageNet, for the paper's two
networks and six others, up to 2023. The full answers are a 1.5 GB file, so
this notebook ships them summed up in `data/imagenet.csv`, with the script that made it.

The *curve* is a second fix that also leaves every answer as it was. From the same labelled
images, it learns how often the network is right at each confidence, and only asks that this
never falls as confidence grows.
