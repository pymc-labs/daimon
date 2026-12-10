"""The data store's low-level pieces, each in its own module, so importing one builds nothing:
``open`` opens the store from the settings (its engine and the check of its login), ``login``
is that check, ``roles`` the role names its migrations make, ``query`` the rows of a query
parsed into a model.
"""
