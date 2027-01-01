- **Applying Spaces or changing a Space's connection sharing preserves an agent rename that changed the stored settings.**
  `daimon spaces apply`, and sharing or stopping sharing a connection kept to its Spaces, could
  put the agent's old name back when it was renamed at the same moment. The change is now refused
  and the rename stays. Make the change again.
