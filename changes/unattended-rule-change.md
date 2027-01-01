- **A role rule tightened while an unattended run is being checked is obeyed.**
  The managed session gate, the native owner gate and headless session creation
  each look up whether the run's owner holds the roles its agent needs. If an
  admin changes those roles during one of these lookups, the owner must now meet
  both the earlier rule and the new one. Before, only the earlier rule counted.
