## Seven models, three networks, two ways to split

Every model trains ten times on the paper's split and ten times on random ones of the same
size. The paper's own model gets 100 random splits.

Training stops early by the rule in the
[authors' code](https://github.com/tkipf/gcn): when the validation loss is above its average
over the last ten epochs. The paper says it in other words, "if the validation loss does not
decrease for 10 consecutive epochs". On Citeseer the rule now and then stops a run after a
dozen epochs, before it has learned anything. *Runs that gave up* counts them.
