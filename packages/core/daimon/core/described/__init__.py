"""One description per built-in tool, and the lists computed from it.

Every tool Daimon's servers register is described once, from a read of its code:

- `shape` holds the types of a description: `Described`, its `Part`s and its `Rule`.
- `facts` holds what today's name lists say about a tool (`Today`), beside its
  declaration and never on it.
- `families` holds the descriptions, one module per module that registers tools.
- `table` joins them into `TABLE` and answers what a call is: its part, its op, its
  rule and its revision.
- `asks` says, for a path, who asks a person before a tool the owner's rule decides runs:
  the server's stored card, or, where the server cannot, nobody, and the call is refused.
"""
