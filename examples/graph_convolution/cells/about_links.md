## The data

Each paper is a node: which words it holds, its field, and its citations, read as links that
go both ways. The training set has 20 papers a field. Another 500 say when to stop, and
1,000 are the test.

The paper takes its table of link counts from an earlier one. Half the length of the
published lists gives exactly those counts. The lists name some links twice, and some papers
as citing themselves; `links` counts each pair of different papers once.

## The model

A layer replaces what each paper holds with an average over itself and its neighbors, and
then mixes the result with weights it learns. Two layers let a paper see two links away. The
seven models below differ in that average alone, and the last of them has no links at all.
