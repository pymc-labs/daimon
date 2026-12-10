- **Server history: the one-command demo proves add-ons end to end.**
  `docker compose -f compose.demo.yml up --build` builds Daimon's image, then a demo
  image FROM it with the made-up notes add-on installed, and starts a second server
  with Server history off. The scripted conversation runs the operator's own commands
  (`daimon workspace-file`, `daimon addons bind`, `daimon identity link`), checks that
  each person reads only their own and their groups' notes as the file changes, reads
  back the read receipts, and shows the tool is not offered in a second workspace
  that binds nothing, nor by the server with Server history off.
