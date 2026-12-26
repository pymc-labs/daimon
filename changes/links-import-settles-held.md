- **A newer account-link export settles the links that still wait.** When an
  operator runs `daimon cutover links import` again, it removes a waiting link of
  a person the new file names if the file refuses that link or no longer gives
  it. `--dry-run` lists what would go. A waiting link of a person the file does
  not name is listed for the operator. Links on accounts stay. If an import put
  a link on an account under the person's other chat ID, company data refused
  that person; the next import corrects it.
