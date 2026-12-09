- **Add-ons: read-only tool families an operator builds into the image.** A package
  installed beside Daimon declares a family through `daimon.core.extend` and an entry
  point in the `daimon.addons` group. `daimon addons check` lists each family the image
  declares and each add-on refused with its reason, and exits 1 when any is refused; a
  broken or clashing add-on never stops the server. `daimon addons bind`, `unbind` and `bindings`
  keep each workspace's binding of a family's connection, with settings the family's own
  model checks. The product image carries no add-on. The upgrade adds the
  `addon_bindings` table.
