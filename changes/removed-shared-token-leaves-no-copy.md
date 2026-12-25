- **Removing an agent's shared token in the web app removes it everywhere.**
  Copies of the token stayed in people's Claude vaults, so Claude agents could
  go on using a token an admin had removed. Daimon now deletes those copies too.
  If one can't be deleted, the web app says so and Remove finishes the job, also
  after a reload. People's own sign-ins stay. Daimon's own server no longer
  offers a token field.
