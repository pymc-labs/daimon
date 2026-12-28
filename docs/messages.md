# Messages from Daimon

Daimon sends three kinds of private message about connections and workflows, and a person or an admin chooses who gets each. Admins pick who gets the first two, and until they do nobody does. A request made while nobody is picked waits in the inbox, and a later pick sends nothing old.

| Message | Goes to | Default |
| --- | --- | --- |
| Tasks with no owner | The admins picked | Nobody |
| Publish requests | The admins picked | Nobody |
| Your routines, watches and workflows | Their owner | On |

The last kind asks an owner once for a connection a task needs and they have not said yes to. It also carries an agent's publish request to the workflow's owner and to the person whose agent asked, and tells that person the answer.

Anyone can turn a kind off for themselves, and that wins over being picked. An admin sees who turned it off, and cannot turn it back on for them. Every message ends with **Stop these**, which turns that kind off for the person who pressed it and changes nothing else on the card. Turning a kind off loses nothing: a request stays in the inbox, and a routine still waits for its yes. A person whose agent asked to publish and who turned these messages off reads the answer on the workflow.

Only a current admin who may be messaged is sent anything, checked at each send, and a workspace without [private messages](direct-messages.md) sends none. Ask Daimon which messages you get, to turn a kind off or on, or, as an admin, to pick or drop a named admin. Chat asks need [Connections](connections.md) on.

<!-- knowledge: web -->
In the web app, **Messages** on the Connections tab and in the workflow Inbox holds the same choices. Admins also pick who gets each of the first two there.
<!-- /knowledge -->
