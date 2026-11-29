- **Workflow expressions treat JSON numbers as one type and say what went wrong.**
  Whole and decimal numbers mix in comparisons and arithmetic (`3 > 2.5`,
  `n + 1.5`), equal values of different types are simply not equal, a decimal,
  list or map result is accepted, and `string()` gives JSON text. A failing
  expression names the field, the function and the value, without a dump.
  Publish now refuses names an expression cannot read (a misspelled `inputs`, a
  For each name used outside its loop) and functions that do not exist or take
  other values.
