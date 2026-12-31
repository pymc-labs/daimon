---- MODULE MC ----
\* Release orders for the configs: a TLC config file cannot write a tuple.
EXTENDS MessageLifecycle
Ord_dn == <<"dark", "new">>
Ord_dnd == <<"dark", "new", "dark">>
Ord_n == <<"new">>
Ord_nd == <<"new", "dark">>
Ord_ndn == <<"new", "dark", "new">>
Ord_nn == <<"new", "new">>
Ord_non == <<"new", "old", "new">>
Ord_od == <<"old", "dark">>
Ord_odn == <<"old", "dark", "new">>
Ord_on == <<"old", "new">>
====
